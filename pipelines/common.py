"""Shared helpers for both pipelines (Spark session, GCS/BigQuery config, sinks).

Distilled from the lab notebooks:
  * Lab7_4 / Lab7_5  - Spark session config, gs:// setup, BigQuery read/write with temporaryGcsBucket
  * Lab9_3           - foreachBatch -> BigQuery

Everything is controlled with environment variables (see .env), which docker-compose passes to the driver container.
"""
import os

from pyspark import SparkConf
from pyspark.sql import DataFrame, SparkSession

LOCAL_OUT = "/home/jovyan/data/out"


def get_spark(app_name: str, cores_max: int = 1, driver_memory: str = "2g") -> SparkSession:
    """Create a SparkSession on the standalone cluster with GCS + BigQuery configured."""
    conf = SparkConf()
    conf.setMaster(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
    conf.setAppName(app_name)
    conf.set("spark.driver.memory", driver_memory)
    conf.set("spark.cores.max", str(cores_max))       # one app must not grab the whole cluster
    conf.set("spark.executor.cores", "1")
    conf.set("spark.driver.cores", "1")
    spark = SparkSession.builder.config(conf=conf).getOrCreate()

    # gs:// support (needed every time GCS is used - see Lab7_5)
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
    hconf.set("fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
    key = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if key and os.path.exists(key):                   # laptop: service-account key instead of a VM identity
        hconf.set("google.cloud.auth.service.account.enable", "true")
        hconf.set("google.cloud.auth.service.account.json.keyfile", key)

    # staging bucket used by the BigQuery connector when writing (see Lab7_4)
    if os.getenv("TEMP_BUCKET"):
        spark.conf.set("temporaryGcsBucket", os.environ["TEMP_BUCKET"])
    return spark


def kafka_bootstrap() -> str:
    return os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")


def gcs_path(*parts: str) -> str:
    """gcs_path('bronze', 'orders') -> gs://<DATA_BUCKET>/bronze/orders"""
    return "gs://" + "/".join([os.environ["DATA_BUCKET"], *parts])


def input_path(*parts: str) -> str:
    """input_path('services', 'services-2025-10.csv') -> <INPUT_BASE>/services/services-2025-10.csv

    INPUT_BASE is either a local folder (/home/jovyan/data/raw or .../data/sample) or the GCS bronze layer
    (gs://<DATA_BUCKET>/bronze). Both use the same layout (services/, disruptions/, stations/),
    so the pipelines do not care which one they read from.
    """
    base = os.getenv("INPUT_BASE", "/home/jovyan/data/raw").rstrip("/")
    return "/".join([base, *parts])


def checkpoint_path(stream_name: str) -> str:
    """One checkpoint directory PER streaming query (sharing one causes StateSchemaNotCompatible - Lab 9 Live)."""
    return f"/home/jovyan/checkpoint/{stream_name}"


# ---------------------------------------------------------------- sinks ---
def write_bigquery(df: DataFrame, table: str, mode: str = "append") -> None:
    """table = 'dataset.table' (project comes from PROJECT_ID)."""
    project = os.environ["PROJECT_ID"]
    (df.write.format("bigquery")
       .option("table", f"{project}.{table}")
       .option("parentProject", project)
       .mode(mode).save())


def write_gcs(df: DataFrame, path: str, fmt: str = "parquet", mode: str = "overwrite", partition_by=None) -> None:
    writer = df.write.format(fmt).mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def write_local(df: DataFrame, name: str, fmt: str = "parquet", mode: str = "overwrite") -> None:
    df.write.format(fmt).mode(mode).save(f"{LOCAL_OUT}/{name}")


def write_silver(df: DataFrame, name: str, mode: str = "overwrite") -> None:
    """SILVER layer = cleaned parquet files. Stays in files (not BigQuery) whichever OUTPUT_TARGET is chosen:
    local -> /home/jovyan/data/out/silver/<name>;  gcs or bigquery -> gs://<DATA_BUCKET>/silver/<name>."""
    if os.getenv("OUTPUT_TARGET", "local") == "local":
        write_local(df, f"silver/{name}", mode=mode)
    else:
        write_gcs(df, gcs_path("silver", name), mode=mode)
    print(f"[write_silver] {name}")


def read_silver(spark: SparkSession, name: str) -> DataFrame:
    """Read a silver table written by write_silver (same location rules)."""
    if os.getenv("OUTPUT_TARGET", "local") == "local":
        return spark.read.parquet(f"{LOCAL_OUT}/silver/{name}")
    return spark.read.parquet(gcs_path("silver", name))


def write_result(df: DataFrame, name: str, mode: str = "overwrite") -> None:
    """Write a finished result according to OUTPUT_TARGET = local | gcs | bigquery.

    local     -> /home/jovyan/data/out/<name>   (parquet; no GCP needed - use while developing)
    gcs       -> gs://<DATA_BUCKET>/gold/<name>  (parquet)
    bigquery  -> <BQ_DATASET>.<name>
    """
    target = os.getenv("OUTPUT_TARGET", "local")
    if target == "local":
        write_local(df, name, mode=mode)
    elif target == "gcs":
        write_gcs(df, gcs_path("gold", name), mode=mode)
    elif target == "bigquery":
        write_bigquery(df, f"{os.environ['BQ_DATASET']}.{name}", mode="overwrite" if mode == "overwrite" else "append")
    else:
        raise ValueError(f"Unknown OUTPUT_TARGET: {target}")
    print(f"[write_result] {name} -> {target}")
