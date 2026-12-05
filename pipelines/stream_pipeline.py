"""PIPELINE 2 - STREAM: live delay monitor per station.

Run (start this FIRST, then the producer; the query reads startingOffsets=latest):
    ./scripts/submit.sh stream_pipeline.py --sink console      # look at the output in the terminal first
    ./scripts/submit.sh stream_pipeline.py --sink bigquery     # then the real sink
    python producer/producer.py --file data/stream/stops-2025-10-14.jsonl --topic ns-stops --speedup 60

Flow:  Kafka topic ns-stops -> parse JSON -> event time -> streaming data quality
       -> stream-static join with the stations reference table (silver, written by the batch pipeline)
       -> watermark + 5 minute tumbling window per station -> KPIs + alert flag -> sink

Needs the batch pipeline to have run once (it writes silver/stations_clean, the static side of the join).
Rules: pure Spark. One checkpoint directory per streaming query (delete checkpoint/ when the schema changes).
"""
import argparse
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType, StructField, StructType

from common import checkpoint_path, get_spark, kafka_bootstrap, read_silver, write_bigquery

TOPIC = os.getenv("STREAM_TOPIC", "ns-stops")
TABLE = "ns_stream_station_window"
TIMEZONE = "Europe/Amsterdam"          # only used to display timestamps; stored instants are timezone-independent

# JSON messages written by scripts/prepare_stream_sample.py
SCHEMA = StructType([
    StructField("stop_id", LongType(), True),
    StructField("station_code", StringType(), True),
    StructField("service_type", StringType(), True),
    StructField("delay_min", IntegerType(), True),        # null when the stop was cancelled
    StructField("cancelled", BooleanType(), True),
    StructField("event_ts_ms", LongType(), True),         # planned time + delay, epoch milliseconds
])

WINDOW = "5 minutes"                   # tumbling window (no slide)
WATERMARK = "10 minutes"               # how long we wait for out-of-order events (data is shuffled by up to 2 min)
MAX_DELAY_MIN = 1440                   # same validity rule as the batch pipeline
SHUFFLE_PARTITIONS = 8                 # small data, one core: 8 state partitions are plenty
ALERT_AVG_DELAY_MIN = 5.0              # alert when the average delay in a window exceeds this ...
ALERT_MIN_STOPS = 3                    # ... and the window has at least this many stops (1 stop is not a trend)


def read_stream(spark, starting_offsets: str) -> DataFrame:
    """Kafka -> parsed columns + event_time (a timestamp built from the producer's event_ts_ms)."""
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka_bootstrap())
           .option("subscribe", TOPIC)
           .option("startingOffsets", starting_offsets)      # "latest": only new messages; "earliest": replay the topic
           .option("failOnDataLoss", "false")
           .load())
    parsed = (raw.selectExpr("CAST(value AS STRING) AS json")
                 .select(F.from_json("json", SCHEMA).alias("d")).select("d.*"))      # malformed JSON -> all NULL
    return parsed.withColumn("event_time", (F.col("event_ts_ms") / 1000).cast("timestamp"))


def clean(sdf: DataFrame) -> DataFrame:
    """Streaming data quality: drop malformed or out-of-range messages, normalise the rest.
    Rules mirror the batch pipeline (completeness, validity, consistency)."""
    return (sdf
            .filter(F.col("stop_id").isNotNull() & F.col("event_time").isNotNull()
                    & F.col("station_code").isNotNull() & (F.trim("station_code") != ""))          # completeness
            .withColumn("station_code", F.upper(F.trim("station_code")))                          # consistency
            .withColumn("cancelled", F.coalesce("cancelled", F.lit(False)))
            .filter(F.col("cancelled") | (F.col("delay_min").between(0, MAX_DELAY_MIN)))           # validity
            .withColumn("delay_min", F.when(F.col("cancelled"), F.lit(None).cast("int")).otherwise(F.col("delay_min"))))


def load_stations(spark) -> DataFrame:
    """Static reference side of the stream-static join: the cleaned stations table of the batch pipeline."""
    return read_silver(spark, "stations_clean").select("station_code", "station_name", "station_type", "lat", "lng")


def enrich_with_stations(sdf: DataFrame, stations: DataFrame) -> DataFrame:
    """Stream-static join (left, broadcast): add name, type and coordinates to every event.
    Unknown codes (foreign stations, ~0.01 percent) are kept, with the code as name."""
    joined = sdf.join(F.broadcast(stations), on="station_code", how="left")
    return (joined.withColumn("station_name", F.coalesce("station_name", F.col("station_code")))
                  .withColumn("station_type", F.coalesce("station_type", F.lit("unknown"))))


def aggregate_station_windows(sdf: DataFrame, watermark: str) -> DataFrame:
    """Watermark + tumbling window per station (Lecture 9: event time, late data).
    A window is finalised, and its state dropped, once the watermark passes its end."""
    return (sdf.withWatermark("event_time", watermark)
               .groupBy(F.window("event_time", WINDOW),
                        "station_code", "station_name", "station_type", "lat", "lng")
               .agg(F.count("*").alias("stops"),
                    F.sum(F.when(F.col("cancelled"), 1).otherwise(0)).alias("cancelled_stops"),
                    F.round(F.avg("delay_min"), 2).alias("avg_delay_min"),        # avg ignores NULL (cancelled) delays
                    F.max("delay_min").alias("max_delay_min"))
               .withColumn("alert", (F.col("stops") >= ALERT_MIN_STOPS) & (F.col("avg_delay_min") > ALERT_AVG_DELAY_MIN))
               .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                       "station_code", "station_name", "station_type", "lat", "lng",
                       "stops", "cancelled_stops", "avg_delay_min", "max_delay_min", "alert"))


def to_bigquery(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink. 'update' mode re-emits a window whenever new events change it, so the table is append-only
    and every row carries processed_at: the dashboard view takes, per (window_start, station_code), the row with
    the latest processed_at."""
    if batch_df.isEmpty():
        return
    out = batch_df.withColumn("processed_at", F.current_timestamp())
    write_bigquery(out, f"{os.environ['BQ_DATASET']}.{TABLE}", mode="append")
    print(f"[stream -> bigquery] batch {batch_id}: {out.count()} window rows")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", choices=["console", "bigquery"], default="console")
    ap.add_argument("--watermark", default=WATERMARK, help='e.g. "1 minute" in the demo to show late events dropped')
    ap.add_argument("--starting-offsets", choices=["latest", "earliest"], default="latest")
    args = ap.parse_args()

    spark = get_spark("stream_pipeline", cores_max=1)
    spark.conf.set("spark.sql.session.timeZone", TIMEZONE)
    # Default is 200 shuffle partitions = 200 tiny state-store tasks per micro-batch on our single core (minutes per
    # batch). The value is stored in the checkpoint: delete checkpoint/stream_* after changing it.
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))

    events = enrich_with_stations(clean(read_stream(spark, args.starting_offsets)), load_stations(spark))
    result = aggregate_station_windows(events, args.watermark)

    writer = (result.writeStream.outputMode("update")
                    .option("checkpointLocation", checkpoint_path(f"stream_{args.sink}")))
    if args.sink == "console":
        query = writer.format("console").option("truncate", "false").option("numRows", 30).start()
    else:
        query = writer.foreachBatch(to_bigquery).trigger(processingTime="30 seconds").start()
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
