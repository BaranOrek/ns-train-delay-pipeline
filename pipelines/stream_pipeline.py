"""PIPELINE 2 - STREAM  (skeleton: fill in the TODOs for your dataset)

Run:  ./scripts/submit.sh stream_pipeline.py --sink console      # first, to see output in the logs
      ./scripts/submit.sh stream_pipeline.py --sink bigquery     # then, the real sink

Flow: Kafka topic -> parse JSON -> event time -> (optional) enrich with static data -> watermark + window agg -> sink
Reference notebooks: lab9/Lab9_Ex1_v3.ipynb (Kafka + from_json + window), Lab9_7.ipynb (watermark),
                     Lab9_8.ipynb (stream-static join), Lab9_3.ipynb (foreachBatch -> BigQuery).
Rules: pure Spark. One checkpoint directory per streaming query.
"""
import argparse
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from common import checkpoint_path, get_spark, kafka_bootstrap, write_bigquery

TOPIC = os.getenv("STREAM_TOPIC", "events")      # TODO: your input topic

# ---- TODO 1: schema of the JSON messages your producer sends --------------------------------
SCHEMA = StructType([
    StructField("key_field", StringType(), True),        # TODO: e.g. sensor_id / station_id / user_id
    StructField("value_field", DoubleType(), True),      # TODO: the measurement you aggregate
    StructField("event_ts_ms", LongType(), True),        # TODO: event time in epoch milliseconds
])
KEY_COL, VALUE_COL, EVENT_TS_COL = "key_field", "value_field", "event_ts_ms"
WINDOW, SLIDE, WATERMARK = "1 minute", "30 seconds", "2 minutes"      # TODO: tune


def read_stream(spark) -> DataFrame:
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", kafka_bootstrap())
           .option("subscribe", TOPIC)
           .option("startingOffsets", "latest")          # "earliest" to replay what is already in the topic
           .option("failOnDataLoss", "false")
           .load())
    parsed = (raw.selectExpr("CAST(value AS STRING) AS json")
                 .select(F.from_json("json", SCHEMA).alias("d")).select("d.*"))
    return parsed.withColumn("event_time", (F.col(EVENT_TS_COL) / 1000).cast("timestamp"))


def clean(sdf: DataFrame) -> DataFrame:
    """Streaming data quality: drop malformed / out-of-range records."""
    return sdf.filter(F.col(KEY_COL).isNotNull() & F.col("event_time").isNotNull())    # TODO: more rules


def enrich(sdf: DataFrame, spark) -> DataFrame:
    """OPTIONAL stream-static join (Lab9_8): add reference data (CSV in ./data, GCS or BigQuery) to each event."""
    # static = spark.read.option("header", "true").csv("/home/jovyan/data/reference.csv")
    # return sdf.join(static, on=KEY_COL, how="left")
    return sdf


def aggregate(sdf: DataFrame) -> DataFrame:
    """Windowed aggregation with watermark (late-data handling, Lecture 9)."""
    return (sdf.withWatermark("event_time", WATERMARK)
               .groupBy(F.window("event_time", WINDOW, SLIDE), F.col(KEY_COL))
               .agg(F.count("*").alias("n_events"), F.avg(VALUE_COL).alias("avg_value"))      # TODO
               .select(F.col("window.start").alias("window_start"),
                       F.col("window.end").alias("window_end"), KEY_COL, "n_events", "avg_value"))


def to_bigquery(batch_df: DataFrame, batch_id: int) -> None:
    """foreachBatch sink (Lab9_3). 'update' mode may re-emit a window, so keep the table append-only and
    de-duplicate in the query/dashboard (latest window_start + key), or write with mode 'overwrite' per batch."""
    write_bigquery(batch_df, f"{os.environ['BQ_DATASET']}.stream_result", mode="append")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", choices=["console", "bigquery", "kafka"], default="console")
    args = ap.parse_args()

    spark = get_spark("stream_pipeline", cores_max=1)
    result = aggregate(enrich(clean(read_stream(spark)), spark))

    writer = result.writeStream.outputMode("update").option("checkpointLocation", checkpoint_path(f"stream_{args.sink}"))
    if args.sink == "console":
        query = writer.format("console").option("truncate", "false").start()
    elif args.sink == "bigquery":
        query = writer.foreachBatch(to_bigquery).trigger(processingTime="30 seconds").start()
    else:  # kafka: results go to a second topic (needs a single string column called 'value')
        out = result.select(F.to_json(F.struct("*")).alias("value"))
        query = (out.writeStream.format("kafka").outputMode("update")
                    .option("kafka.bootstrap.servers", kafka_bootstrap()).option("topic", TOPIC + "_out")
                    .option("checkpointLocation", checkpoint_path("stream_kafka")).start())
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
