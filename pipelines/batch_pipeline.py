"""PIPELINE 1 - BATCH  (skeleton: fill in the TODOs for your dataset)

Run:  ./scripts/submit.sh batch_pipeline.py

Complexity target (Lab 8 Live, Exercise 1 - "the complexity expected by Assignment 2"):
  >= 2 sources  ->  cleaning / quality checks  ->  join  ->  window function / aggregation  ->  result table
Reference notebooks: lab7/Lab7_4.ipynb (BigQuery), Lab7_5.ipynb (GCS), lab8/AdvancedDF.ipynb (window, join),
                     lab8/Advanced_DF_EX1.ipynb (the full example). Write your own logic; do not copy them.
Rules: pure Spark DataFrame / Spark SQL. No pandas, no ML needed.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common import get_spark, gcs_path, write_gcs, write_result

# ---- TODO 1: describe your sources ----------------------------------------------------------
# Put raw files in ./data (visible in the container as /home/jovyan/data) or in gs://<DATA_BUCKET>/bronze/...
SOURCE_A = "/home/jovyan/data/source_a.csv"       # TODO
SOURCE_B = "/home/jovyan/data/source_b.csv"       # TODO


def read_sources(spark):
    """BRONZE: read raw data as-is. Define explicit schemas for anything big (inferSchema is slow and unreliable)."""
    a = spark.read.option("header", "true").option("inferSchema", "true").csv(SOURCE_A)
    b = spark.read.option("header", "true").option("inferSchema", "true").csv(SOURCE_B)
    # From GCS instead:  spark.read.csv(gcs_path("bronze", "source_a.csv"), header=True)
    # From BigQuery:     spark.read.format("bigquery").load(f"{PROJECT_ID}.{dataset}.{table}")
    return a, b


def clean(df: DataFrame) -> DataFrame:
    """SILVER: data quality (Lecture 7) - completeness, validity, uniqueness, consistency.

    Ideas:
      df.dropDuplicates([...])                                   # uniqueness
      df.filter(F.col("x").isNotNull())                          # completeness
      df.filter(F.col("price").between(0, 100000))               # validity (range)
      F.to_timestamp(...), F.trim(F.lower(...)), .cast(...)      # consistency / types
    """
    raise NotImplementedError("TODO 2: cleaning rules")


def integrate(a: DataFrame, b: DataFrame) -> DataFrame:
    """Combine the sources (Lecture 7: resolve schema / value heterogeneity first, then join)."""
    raise NotImplementedError("TODO 3: join / union of the two sources")


def transform(df: DataFrame) -> DataFrame:
    """GOLD: the business answer. Typical building blocks:

    w = Window.partitionBy("group_col").orderBy(F.col("metric").desc())
    df.withColumn("rank", F.dense_rank().over(w)).filter("rank <= 3")
    df.groupBy("k").agg(F.count("*").alias("n"), F.avg("m").alias("avg_m"))
    """
    raise NotImplementedError("TODO 4: aggregations / window functions that answer your business question")


def main():
    spark = get_spark("batch_pipeline", cores_max=2)

    a_raw, b_raw = read_sources(spark)
    a, b = clean(a_raw), clean(b_raw)           # TODO: or separate clean_a / clean_b
    # write_gcs(a, gcs_path("silver", "source_a"))    # optional: persist the silver layer
    joined = integrate(a, b)
    result = transform(joined)
    result.show(20, truncate=False)

    write_result(result, "batch_result")        # local | gcs | bigquery  (OUTPUT_TARGET in .env)
    spark.stop()


if __name__ == "__main__":
    main()
