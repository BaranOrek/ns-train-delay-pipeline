#!/usr/bin/env bash
# Submit a pipeline from ./pipelines to the Spark cluster (same mechanism as the lab 8 Live "spark-submit" demo).
#   ./scripts/submit.sh batch_pipeline.py
#   ./scripts/submit.sh stream_pipeline.py --sink bigquery
#
# OUTPUT_TARGET and INPUT_BASE can be overridden per run (docker exec does not inherit the shell's variables,
# so they are forwarded explicitly; without them the values from .env / docker-compose are used):
#   OUTPUT_TARGET=local ./scripts/submit.sh batch_pipeline.py
#   OUTPUT_TARGET=bigquery INPUT_BASE=gs://de-ns-trains-data/bronze ./scripts/submit.sh batch_pipeline.py
set -euo pipefail
SCRIPT="$1"; shift

ENV_ARGS=()
for var in OUTPUT_TARGET INPUT_BASE; do
  if [ -n "${!var:-}" ]; then
    ENV_ARGS+=(-e "${var}=${!var}")
  fi
done

docker exec ${ENV_ARGS[@]+"${ENV_ARGS[@]}"} spark-driver-app spark-submit \
  --master spark://spark-master:7077 \
  "/home/jovyan/pipelines/${SCRIPT}" "$@"
