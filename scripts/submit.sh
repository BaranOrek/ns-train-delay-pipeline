#!/usr/bin/env bash
# Submit a pipeline from ./pipelines to the Spark cluster (same mechanism as the lab 8 Live "spark-submit" demo).
#   ./scripts/submit.sh batch_pipeline.py
#   ./scripts/submit.sh stream_pipeline.py --sink bigquery
set -euo pipefail
SCRIPT="$1"; shift
docker exec spark-driver-app spark-submit \
  --master spark://spark-master:7077 \
  "/home/jovyan/pipelines/${SCRIPT}" "$@"
