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
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

from common import get_spark, input_path, read_silver, write_result, write_silver

MONTH = "2025-10"                 # which monthly services file (must match scripts/download_data.sh)
YEAR = MONTH.split("-")[0]
TIMEZONE = "Europe/Amsterdam"     # local time: used to read offset-less timestamps and to group by day/hour
MAX_DELAY_MIN = 24 * 60           # validity range for a delay: [0, 1440] minutes (data max is ~286)

DELAYED_MIN = 3                   # a stop counts as "delayed" from 3 minutes (NS punctuality rule of thumb)
ANALYSIS_COUNTRY = "NL"           # worst-station ranking and disruption impact look at Dutch stations only
MIN_STOPS_PER_DAY = 50            # ranking only stations with enough stops that day (avoids 1-stop outliers)
TOP_N = 5                         # worst N stations per day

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
def read_raw_csv(spark, schema: StructType, *path_parts: str) -> DataFrame:
    """BRONZE: read a raw CSV as-is. escape='"' because quotes inside quoted fields are doubled in these files."""
    return (spark.read.schema(schema)
            .option("header", "true").option("escape", '"').option("mode", "PERMISSIVE")
            .csv(input_path(*path_parts)))


def read_bronze_sources(spark):
    services = read_raw_csv(spark, SERVICES_SCHEMA, "services", f"services-{MONTH}.csv")
    disruptions = read_raw_csv(spark, DISRUPTIONS_SCHEMA, "disruptions", f"disruptions-{YEAR}.csv")
    stations = read_raw_csv(spark, STATIONS_SCHEMA, "stations", "stations-2023-09.csv")
    return services, disruptions, stations


# ------------------------------------------------------------------------------ silver ---
def violation_flag(condition) -> "F.Column":
    """A rule violation flag that is never NULL (NULL would silently drop the row in a filter)."""
    return F.coalesce(condition, F.lit(False))


def count_rows_where(condition) -> "F.Column":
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
               .withColumn("v_missing_key", violation_flag(F.col("stop_id").isNull() | F.col("station_code").isNull()
                                                 | (F.col("station_code") == "")))
               .withColumn("v_no_time", violation_flag(F.col("arrival_time").isNull() & F.col("departure_time").isNull()))
               .withColumn("v_bad_timestamp",
                           violation_flag((F.col("arrival_time_raw").isNotNull() & F.col("arrival_time").isNull())
                                | (F.col("departure_time_raw").isNotNull() & F.col("departure_time").isNull())))
               .withColumn("v_delay_range", violation_flag(F.col("delay_raw").isNotNull()
                                                 & ((F.col("delay_raw") < 0) | (F.col("delay_raw") > MAX_DELAY_MIN))))
               # consistency: a cancelled stop has no real delay (the file stores 0) -> NULL so averages ignore it
               .withColumn("stop_time", F.coalesce("arrival_time", "departure_time"))
               .withColumn("delay_min", F.when(F.col("stop_cancelled"), F.lit(None).cast("int")).otherwise(F.col("delay_raw")))
               .withColumn("actual_time", F.expr("stop_time + make_dt_interval(0, 0, delay_min, 0)"))
               # replacement buses are not trains: flag them so KPIs can exclude them
               .withColumn("is_replacement_bus", F.col("service_type").rlike("(?i)bus ipv trein")))

    s = flagged.agg(
        F.count("*").alias("rows_after_dedup"),
        count_rows_where(F.col("v_missing_key")).alias("missing_key"),
        count_rows_where(F.col("v_no_time")).alias("no_time"),
        count_rows_where(F.col("v_bad_timestamp")).alias("bad_timestamp"),
        count_rows_where(F.col("v_delay_range")).alias("delay_range"),
        count_rows_where(F.col("stop_cancelled")).alias("cancelled"),
        count_rows_where(F.col("is_replacement_bus")).alias("bus"),
        count_rows_where(F.col("arrival_time").isNull()).alias("no_arrival"),
        count_rows_where(F.col("departure_time").isNull()).alias("no_departure"),
        count_rows_where(F.col("delay_min") > 240).alias("extreme"),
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
               .withColumn("v_no_start", violation_flag(F.col("start_time").isNull()))
               .withColumn("v_no_end", violation_flag(F.col("start_time").isNotNull() & F.col("end_time").isNull()))
               .withColumn("v_end_before_start", violation_flag(F.col("end_time") < F.col("start_time")))
               .withColumn("duration_mismatch", violation_flag(F.abs(computed_min - F.col("duration_min_raw")) > 2)))
    s = flagged.agg(
        F.count("*").alias("rows_after_dedup"),
        count_rows_where(F.col("v_no_start")).alias("no_start"),
        count_rows_where(F.col("v_no_end")).alias("no_end"),
        count_rows_where(F.col("v_end_before_start")).alias("end_before_start"),
        count_rows_where(F.col("duration_mismatch")).alias("duration_mismatch"),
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


def print_quality_report(title: str, report) -> None:
    print(f"\n=== Data quality report: {title} ===")
    print(f"{'dimension':<13} {'rule':<58} {'rows':>10}  action")
    for dimension, rule, rows, action in report:
        print(f"{dimension:<13} {rule:<58} {rows:>10}  {action}")


def quality_report_to_df(spark, source: str, report) -> DataFrame:
    return spark.createDataFrame([(source, d, r, int(n), a) for d, r, n, a in report],
                                 "source string, dimension string, rule string, rows long, action string")


# ------------------------------------------------------------------------------ gold ---
def build_enriched_stops(services: DataFrame, stations: DataFrame, disruptions: DataFrame) -> DataFrame:
    """Combine the three silver tables into one row per train stop, enriched with station data and the
    disruption (if any) that was active at that station at that moment.

    1. services x stations   - left join on station_code (small table, broadcast); unmatched -> 'unknown'
    2. services x disruptions - range join: same station AND stop time between the disruption's start and end.
       A stop can fall in several overlapping disruptions; we keep the longest one (row_number window), so the
       result still has exactly one row per stop.
    """
    # replacement buses are not trains: leave them out of the punctuality analysis
    trains = services.filter(~F.col("is_replacement_bus"))

    station_dim = stations.select("station_code", F.col("station_name").alias("official_name"),
                                  "station_type", "country", "lat", "lng")
    stops = (trains.join(F.broadcast(station_dim), "station_code", "left")
             .withColumn("station_matched", F.col("official_name").isNotNull())
             .withColumn("station_name", F.coalesce("official_name", "station_name"))
             .withColumn("station_type", F.coalesce("station_type", F.lit("unknown")))
             .withColumn("country", F.coalesce("country", F.lit("unknown")))
             .drop("official_name")
             # the moment the train really was at the station (cancelled stops have no actual time)
             .withColumn("observed_time", F.coalesce("actual_time", "stop_time"))
             .withColumn("stop_date", F.to_date("stop_time")))

    # one row per (disruption, affected station)
    disruption_stations = (disruptions
                           .select("disruption_id", "cause_group", "start_time", "end_time",
                                   F.explode("station_codes").alias("d_station_code"))
                           .filter(F.col("d_station_code") != "")
                           .withColumn("d_seconds", F.unix_timestamp("end_time") - F.unix_timestamp("start_time")))

    in_disruption = stops.join(
        F.broadcast(disruption_stations),
        (stops["station_code"] == disruption_stations["d_station_code"])
        & stops["observed_time"].between(disruption_stations["start_time"], disruption_stations["end_time"]),
        "inner")
    longest_first = Window.partitionBy("stop_id").orderBy(F.col("d_seconds").desc(), F.col("disruption_id"))
    stop_disruption = (in_disruption
                       .withColumn("rn", F.row_number().over(longest_first)).filter(F.col("rn") == 1)
                       .select("stop_id", "disruption_id", F.col("cause_group").alias("disruption_cause")))

    return (stops.join(stop_disruption, "stop_id", "left")
            .withColumn("during_disruption", F.col("disruption_id").isNotNull())
            .withColumn("cause_group", F.coalesce("disruption_cause", F.lit("none")))
            .drop("disruption_cause"))


def delay_aggregations():
    """Aggregations shared by the gold tables. delay_min is NULL for cancelled stops, so avg/max ignore them."""
    has_delay = F.col("delay_min").isNotNull()
    return [
        F.count("*").alias("stops"),
        F.sum(F.col("stop_cancelled").cast("int")).alias("cancelled_stops"),
        F.round(F.avg("delay_min"), 2).alias("avg_delay_min"),
        F.max("delay_min").alias("max_delay_min"),
        # share of stops (with a known delay) that were delayed by DELAYED_MIN minutes or more
        F.round(100 * F.avg(F.when(has_delay, (F.col("delay_min") >= DELAYED_MIN).cast("double"))), 2).alias("pct_delayed"),
        # share of all stops that were cancelled
        F.round(100 * F.sum(F.col("stop_cancelled").cast("int")) / F.count("*"), 2).alias("pct_cancelled"),
    ]


def build_gold_tables(stops: DataFrame) -> dict:
    """GOLD: answer the business questions. Returns {table_name: DataFrame}."""
    # 1) station x day KPIs
    #    (all countries, the 'country' column lets a dashboard filter)
    station_daily = (stops.groupBy("stop_date", "station_code", "station_name", "station_type", "country")
                     .agg(*delay_aggregations()))

    # 2) worst TOP_N stations per day, ANALYSIS_COUNTRY only (only stations with enough stops that day).
    #    Filter BEFORE ranking: filtering a ranking afterwards would leave gaps instead of a Dutch top N.
    worst_first = Window.partitionBy("stop_date").orderBy(F.col("avg_delay_min").desc(), F.col("stops").desc())
    worst_stations = (station_daily.filter((F.col("country") == ANALYSIS_COUNTRY) & (F.col("stops") >= MIN_STOPS_PER_DAY))
                      .withColumn("rank_in_day", F.dense_rank().over(worst_first))
                      .filter(F.col("rank_in_day") <= TOP_N))

    # 3) delay by disruption cause, compared with stops that had no active disruption ('none').
    #    ANALYSIS_COUNTRY only, so the 'none' baseline holds the same kind of stops as the disruption groups.
    by_cause = (stops.filter(F.col("country") == ANALYSIS_COUNTRY)
                .groupBy("cause_group").agg(*delay_aggregations()))
    baseline = F.max(F.when(F.col("cause_group") == "none", F.col("avg_delay_min"))).over(Window.partitionBy())
    disruption_impact = by_cause.withColumn("delay_vs_no_disruption_min",
                                            F.round(F.col("avg_delay_min") - baseline, 2))

    return {
        "ns_station_daily": station_daily,
        "ns_worst_stations_daily": worst_stations,
        "ns_disruption_impact": disruption_impact,
    }


# ------------------------------------------------------------------------------ main ---
def main():
    spark = get_spark("batch_pipeline", cores_max=2)
    spark.conf.set("spark.sql.session.timeZone", TIMEZONE)

    services_raw, disruptions_raw, stations_raw = read_bronze_sources(spark)
    services, services_report = clean_services(services_raw)
    disruptions, disruptions_report = clean_disruptions(disruptions_raw)
    stations, stations_report = clean_stations(stations_raw)

    print_quality_report("services", services_report)
    print_quality_report("disruptions", disruptions_report)
    print_quality_report("stations", stations_report)

    # SILVER layer (parquet): local -> data/out/silver/..., gcs or bigquery target -> gs://<DATA_BUCKET>/silver/...
    write_silver(services, "services_clean")
    write_silver(disruptions, "disruptions_clean")
    write_silver(stations, "stations_clean")
    all_reports = (quality_report_to_df(spark, "services", services_report)
                   .unionByName(quality_report_to_df(spark, "disruptions", disruptions_report))
                   .unionByName(quality_report_to_df(spark, "stations", stations_report)))
    write_silver(all_reports, "dq_report")

    # GOLD layer: read the stored silver back (so gold depends on the persisted layer, not on the cleaning code)
    spark.catalog.clearCache()
    stops = build_enriched_stops(read_silver(spark, "services_clean"), read_silver(spark, "stations_clean"),
                      read_silver(spark, "disruptions_clean")).persist(StorageLevel.MEMORY_AND_DISK)

    join_stats = stops.agg(F.count("*").alias("stops"),
                           count_rows_where(F.col("station_matched")).alias("station_matched"),
                           count_rows_where(F.col("during_disruption")).alias("during_disruption")).first()
    print(f"\n[enriched_stops] train stops: {join_stats['stops']}"
          f" | matched to a station: {join_stats['station_matched']}"
          f" | during an active disruption: {join_stats['during_disruption']}")

    for name, table in build_gold_tables(stops).items():
        print(f"\n=== {name} ===")
        table.orderBy(*(["stop_date", "rank_in_day"] if name == "ns_worst_stations_daily"
                        else ["avg_delay_min"] if name == "ns_disruption_impact"
                        else ["stop_date", "station_code"])).show(10, truncate=False)
        write_result(table, name)      # local | gcs | bigquery  (OUTPUT_TARGET in .env)

    spark.stop()


if __name__ == "__main__":
    main()
