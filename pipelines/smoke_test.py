"""Smoke test for the platform: runs on the cluster, no dataset needed.

    ./scripts/submit.sh smoke_test.py

Checks, in order: Spark cluster -> window function -> write_result (OUTPUT_TARGET).
Delete this file once your own pipelines work.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import get_spark, write_result

spark = get_spark("smoke_test")

# PySpark needs the SAME Python minor version on the driver (Jupyter image) and the workers (python3.13 image).
import sys
driver_py = sys.version.split()[0]
worker_py = spark.sparkContext.parallelize([0], 1).map(lambda _: __import__("sys").version.split()[0]).collect()[0]
print(f"[versions] spark={spark.version} driver_python={driver_py} worker_python={worker_py}")
assert driver_py.rsplit(".", 1)[0] == worker_py.rsplit(".", 1)[0], "driver/worker Python minor versions differ!"

df = spark.createDataFrame(
    [("A", "x", 10.0), ("A", "y", 30.0), ("B", "x", 20.0), ("B", "y", 5.0), ("B", "z", 7.5)],
    ["group", "item", "value"],
)

w = Window.partitionBy("group").orderBy(F.col("value").desc())
ranked = df.withColumn("rank_desc", F.dense_rank().over(w))
ranked.show()

write_result(ranked, "smoke_test")
spark.stop()
