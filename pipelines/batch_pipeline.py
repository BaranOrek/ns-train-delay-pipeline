"""PIPELINE 1 - BATCH: NS train punctuality (Rijden de Treinen open data)

Run:  ./scripts/submit.sh batch_pipeline.py

Business goal: which stations and which disruption causes drive train delays in the Netherlands?

Sources (see README "Veri"):
  services    ~1.95 M rows/month, one row per station stop (planned times, delay, cancellation)
  disruptions ~6.7 k rows/year, NS-announced disruptions (cause, affected stations, start/end)
  stations    ~590 rows, Dutch + international stations (type, coordinates)

Layers (medallion):
  bronze = the raw CSV files (local data/raw, or gs://<bucket>/bronze) - never modified
  silver = typed, validated, standardised data  <- this step (Commit 2)
  gold   = KPI / ranking tables                 <- next step (Commit 3)

Rules: pure Spark DataFrame API. No pandas, no ML.
"""
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

from common import get_spark, input_path, write_silver

MONTH = "2025-10"                 # which monthly services file (must match scripts/download_data.sh)
YEAR = MONTH.split("-")[0]
TIMEZONE = "Europe/Amsterdam"     # local time: used to read offset-less timestamps and to group by day/hour
MAX_DELAY_MIN = 24 * 60           # validity range for a delay: [0, 1440] minutes (data max is ~286)

# ------------------------------------------------------------------------------ schemas ---
# Explicit schemas (inferSchema is slow on 2 M rows and guesses wrong). With a schema, Spark ignores the CSV header
# names, so the column names below are the snake_case names used everywhere after this point.
# Timestamps are read as strings and parsed with try_to_timestamp so a malformed value becomes NULL instead of
# failing the whole job (Spark 4 runs in ANSI mode by default).
SERVICES_SCHEMA = StructType([
    StructField("service_id", LongType()),                # Service:RDT-ID
    StructField("service_date", DateType()),              # Service:Date
    StructField("service_type", StringType()),            # Service:Type (Sprinter, Intercity, "Stopbus ipv trein", ...)
    StructField("company", StringType()),                 # Service:Company
    StructField("train_number", StringType()),            # Service:Train number
    StructField("service_cancelled", BooleanType()),      # Service:Completely cancelled
    StructField("service_partly_cancelled", BooleanType()),  # Service:Partly cancelled
    StructField("service_max_delay_min", IntegerType()),  # Service:Maximum delay
    StructField("stop_id", LongType()),                   # Stop:RDT-ID
    StructField("station_code", StringType()),            # Stop:Station code
    StructField("station_name", StringType()),            # Stop:Station name
    StructField("arrival_time_raw", StringType()),        # Stop:Arrival time (RFC 3339, empty at the origin)
    StructField("arrival_delay_min", IntegerType()),      # Stop:Arrival delay
    StructField("arrival_cancelled", BooleanType()),      # Stop:Arrival cancelled
    StructField("departure_time_raw", StringType()),      # Stop:Departure time (RFC 3339, empty at the terminus)
    StructField("departure_delay_min", IntegerType()),    # Stop:Departure delay
    StructField("departure_cancelled", BooleanType()),    # Stop:Departure cancelled
    StructField("platform_changed", BooleanType()),       # Stop:Platform change
    StructField("planned_platform", StringType()),        # Stop:Planned platform
    StructField("actual_platform", StringType()),         # Stop:Actual platform
])

DISRUPTIONS_SCHEMA = StructType([
    StructField("disruption_id", LongType()),             # rdt_id
    StructField("ns_lines", StringType()),
    StructField("rdt_lines", StringType()),
    StructField("rdt_lines_id", StringType()),
    StructField("station_names", StringType()),           # rdt_station_names
    StructField("station_codes_raw", StringType()),       # rdt_station_codes: "DT, DTCP, SDM"
    StructField("cause_nl", StringType()),
    StructField("cause_en", StringType()),
    StructField("statistical_cause_nl", StringType()),
    StructField("statistical_cause_en", StringType()),
    StructField("cause_group", StringType()),
    StructField("start_time_raw", StringType()),          # "2025-01-01 04:16:38", no offset -> local time
    StructField("end_time_raw", StringType()),
    StructField("duration_min_raw", IntegerType()),       # duration_minutes
])

STATIONS_SCHEMA = StructType([
    StructField("rdt_id", IntegerType()),
    StructField("code", StringType()),
    StructField("uic", LongType()),
    StructField("name_short", StringType()),
    StructField("name_medium", StringType()),
    StructField("name_long", StringType()),
    StructField("slug", StringType()),
    StructField("country", StringType()),
    StructField("type", StringType()),
    StructField("geo_lat", DoubleType()),
    StructField("geo_lng", DoubleType()),
])


# ------------------------------------------------------------------------------ bronze ---
def read_csv(spark, schema: StructType, *path_parts: str) -> DataFrame:
    """BRONZE: read a raw CSV as-is. escape='"' because quotes inside quoted fields are doubled in these files."""
    return (spark.read.schema(schema)
            .option("header", "true").option("escape", '"').option("mode", "PERMISSIVE")
            .csv(input_path(*path_parts)))


def read_sources(spark):
    services = read_csv(spark, SERVICES_SCHEMA, "services", f"services-{MONTH}.csv")
    disruptions = read_csv(spark, DISRUPTIONS_SCHEMA, "disruptions", f"disruptions-{YEAR}.csv")
    stations = read_csv(spark, STATIONS_SCHEMA, "stations", "stations-2023-09.csv")
    return services, disruptions, stations


# ------------------------------------------------------------------------------ silver ---
def flag(condition) -> "F.Column":
    """A rule violation flag that is never NULL (NULL would silently drop the row in a filter)."""
    return F.coalesce(condition, F.lit(False))


def count_if(condition) -> "F.Column":
    return F.sum(F.when(condition, 1).otherwise(0))


def clean_services(raw: DataFrame):
    """Data quality for services (Lecture 7: uniqueness, completeness, validity, consistency).
    Returns (silver DataFrame, list of (dimension, rule, rows, action))."""
    typed = (raw
             .withColumn("arrival_time", F.try_to_timestamp("arrival_time_raw"))
             .withColumn("departure_time", F.try_to_timestamp("departure_time_raw"))
             .withColumn("station_code", F.upper(F.trim("station_code")))        # consistency: same code spelling
             .withColumn("station_name", F.trim("station_name"))
             .persist(StorageLevel.MEMORY_AND_DISK))
    raw_rows = typed.count()

    # uniqueness: one row per stop
    deduped = typed.dropDuplicates(["stop_id"])

    stop_cancelled = F.coalesce("arrival_cancelled", F.lit(False)) | F.coalesce("departure_cancelled", F.lit(False))
    delay_raw = F.coalesce("arrival_delay_min", "departure_delay_min")      # arrival delay, at the origin the departure delay
    flagged = (deduped
               .withColumn("stop_cancelled", stop_cancelled)
               .withColumn("delay_raw", delay_raw)
               # completeness / validity violations (these rows are dropped)
               .withColumn("v_missing_key", flag(F.col("stop_id").isNull() | F.col("station_code").isNull()
                                                 | (F.col("station_code") == "")))
               .withColumn("v_no_time", flag(F.col("arrival_time").isNull() & F.col("departure_time").isNull()))
               .withColumn("v_bad_timestamp",
                           flag((F.col("arrival_time_raw").isNotNull() & F.col("arrival_time").isNull())
                                | (F.col("departure_time_raw").isNotNull() & F.col("departure_time").isNull())))
               .withColumn("v_delay_range", flag(F.col("delay_raw").isNotNull()
                                                 & ((F.col("delay_raw") < 0) | (F.col("delay_raw") > MAX_DELAY_MIN))))
               # consistency: a cancelled stop has no real delay (the file stores 0) -> NULL so averages ignore it
               .withColumn("stop_time", F.coalesce("arrival_time", "departure_time"))
               .withColumn("delay_min", F.when(F.col("stop_cancelled"), F.lit(None).cast("int")).otherwise(F.col("delay_raw")))
               .withColumn("actual_time", F.expr("stop_time + make_dt_interval(0, 0, delay_min, 0)"))
               # replacement buses are not trains: flag them so KPIs can exclude them
               .withColumn("is_replacement_bus", F.col("service_type").rlike("(?i)bus ipv trein")))

    s = flagged.agg(
        F.count("*").alias("rows_after_dedup"),
        count_if(F.col("v_missing_key")).alias("missing_key"),
        count_if(F.col("v_no_time")).alias("no_time"),
        count_if(F.col("v_bad_timestamp")).alias("bad_timestamp"),
        count_if(F.col("v_delay_range")).alias("delay_range"),
        count_if(F.col("stop_cancelled")).alias("cancelled"),
        count_if(F.col("is_replacement_bus")).alias("bus"),
        count_if(F.col("arrival_time").isNull()).alias("no_arrival"),
        count_if(F.col("departure_time").isNull()).alias("no_departure"),
        count_if(F.col("delay_min") > 240).alias("extreme"),
    ).first()

    violation = F.col("v_missing_key") | F.col("v_no_time") | F.col("v_bad_timestamp") | F.col("v_delay_range")
    silver = (flagged.filter(~violation)
              .select("service_id", "service_date", "service_type", "company", "train_number",
                      "service_cancelled", "service_partly_cancelled", "service_max_delay_min",
                      "stop_id", "station_code", "station_name", "stop_time", "arrival_time", "departure_time",
                      "stop_cancelled", "delay_min", "actual_time", "is_replacement_bus",
                      "platform_changed", "planned_platform", "actual_platform"))

    report = [
        ("uniqueness", "duplicate stop_id", raw_rows - s["rows_after_dedup"], "dropped"),
        ("completeness", "missing stop_id or station_code", s["missing_key"], "dropped"),
        ("completeness", "neither arrival nor departure time", s["no_time"], "dropped"),
        ("validity", "timestamp present but unparsable", s["bad_timestamp"], "dropped"),
        ("validity", f"delay outside [0, {MAX_DELAY_MIN}] minutes", s["delay_range"], "dropped"),
        ("consistency", "cancelled stop: delay set to NULL (file stores 0)", s["cancelled"], "normalised"),
        ("consistency", "replacement bus service (not a train)", s["bus"], "flagged"),
        ("info", "no arrival time (origin stop)", s["no_arrival"], "kept"),
        ("info", "no departure time (terminus stop)", s["no_departure"], "kept"),
        ("info", "delay above 240 minutes (extreme but plausible)", s["extreme"], "kept"),
    ]
    report.insert(0, ("info", "rows read from bronze", raw_rows, "-"))
    return silver, report


def clean_disruptions(raw: DataFrame):
    typed = (raw
             .withColumn("start_time", F.try_to_timestamp("start_time_raw"))     # offset-less -> TIMEZONE (session)
             .withColumn("end_time", F.try_to_timestamp("end_time_raw"))
             .persist(StorageLevel.MEMORY_AND_DISK))
    raw_rows = typed.count()
    deduped = typed.dropDuplicates(["disruption_id"])

    computed_min = (F.unix_timestamp("end_time") - F.unix_timestamp("start_time")) / 60
    flagged = (deduped
               .withColumn("v_no_start", flag(F.col("start_time").isNull()))
               .withColumn("v_no_end", flag(F.col("start_time").isNotNull() & F.col("end_time").isNull()))
               .withColumn("v_end_before_start", flag(F.col("end_time") < F.col("start_time")))
               .withColumn("duration_mismatch", flag(F.abs(computed_min - F.col("duration_min_raw")) > 2)))
    s = flagged.agg(
        F.count("*").alias("rows_after_dedup"),
        count_if(F.col("v_no_start")).alias("no_start"),
        count_if(F.col("v_no_end")).alias("no_end"),
        count_if(F.col("v_end_before_start")).alias("end_before_start"),
        count_if(F.col("duration_mismatch")).alias("duration_mismatch"),
    ).first()

    violation = F.col("v_no_start") | F.col("v_no_end") | F.col("v_end_before_start")
    silver = (flagged.filter(~violation)
              # consistency: trust the timestamps, not the stored duration
              .withColumn("duration_min", F.round(computed_min).cast("int"))
              # "DT, DTCP, SDM" -> array(DT, DTCP, SDM)
              .withColumn("station_codes", F.split(F.upper(F.trim("station_codes_raw")), r"\s*,\s*"))
              .withColumn("cause_group", F.coalesce("cause_group", F.lit("unknown")))
              .select("disruption_id", "cause_en", "statistical_cause_en", "cause_group", "rdt_lines",
                      "station_codes", "start_time", "end_time", "duration_min"))

    report = [
        ("info", "rows read from bronze", raw_rows, "-"),
        ("uniqueness", "duplicate disruption_id", raw_rows - s["rows_after_dedup"], "dropped"),
        ("completeness", "missing start_time", s["no_start"], "dropped"),
        ("completeness", "missing end_time (cannot place it on the timeline)", s["no_end"], "dropped"),
        ("validity", "end_time before start_time", s["end_before_start"], "dropped"),
        ("consistency", "stored duration differs from end - start by > 2 min", s["duration_mismatch"], "normalised"),
    ]
    return silver, report


def clean_stations(raw: DataFrame):
    typed = (raw.withColumn("code", F.upper(F.trim("code")))
                .persist(StorageLevel.MEMORY_AND_DISK))
    raw_rows = typed.count()
    deduped = typed.dropDuplicates(["code"])
    missing_geo = deduped.filter(F.col("geo_lat").isNull() | F.col("geo_lng").isNull())
    n_missing_geo = missing_geo.count()
    n_after = deduped.count()
    silver = (deduped.filter(F.col("geo_lat").isNotNull() & F.col("geo_lng").isNotNull())
              .select(F.col("code").alias("station_code"), F.col("name_long").alias("station_name"),
                      F.col("type").alias("station_type"), "country", F.col("geo_lat").alias("lat"),
                      F.col("geo_lng").alias("lng")))
    report = [
        ("info", "rows read from bronze", raw_rows, "-"),
        ("uniqueness", "duplicate station code", raw_rows - n_after, "dropped"),
        ("completeness", "missing coordinates", n_missing_geo, "dropped"),
    ]
    return silver, report


def print_report(title: str, report) -> None:
    print(f"\n=== Data quality report: {title} ===")
    print(f"{'dimension':<13} {'rule':<58} {'rows':>10}  action")
    for dimension, rule, rows, action in report:
        print(f"{dimension:<13} {rule:<58} {rows:>10}  {action}")


def report_df(spark, source: str, report) -> DataFrame:
    return spark.createDataFrame([(source, d, r, int(n), a) for d, r, n, a in report],
                                 "source string, dimension string, rule string, rows long, action string")


# ------------------------------------------------------------------------------ main ---
def main():
    spark = get_spark("batch_pipeline", cores_max=2)
    spark.conf.set("spark.sql.session.timeZone", TIMEZONE)

    services_raw, disruptions_raw, stations_raw = read_sources(spark)
    services, services_report = clean_services(services_raw)
    disruptions, disruptions_report = clean_disruptions(disruptions_raw)
    stations, stations_report = clean_stations(stations_raw)

    print_report("services", services_report)
    print_report("disruptions", disruptions_report)
    print_report("stations", stations_report)

    # SILVER layer (parquet): local -> data/out/silver/..., gcs or bigquery target -> gs://<DATA_BUCKET>/silver/...
    write_silver(services, "services_clean")
    write_silver(disruptions, "disruptions_clean")
    write_silver(stations, "stations_clean")
    all_reports = (report_df(spark, "services", services_report)
                   .unionByName(report_df(spark, "disruptions", disruptions_report))
                   .unionByName(report_df(spark, "stations", stations_report)))
    write_silver(all_reports, "dq_report")

    # Commit 3 continues here: integrate (joins) -> transform (KPIs, ranking) -> write_result (gold)
    spark.stop()


if __name__ == "__main__":
    main()
