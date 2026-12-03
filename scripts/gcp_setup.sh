#!/usr/bin/env bash
# One-time GCP resources: GCS buckets (data lake + BigQuery staging) and a BigQuery dataset.
# Usage:  source .env && ./scripts/gcp_setup.sh      (or export the variables yourself)
set -euo pipefail
: "${PROJECT_ID:?}" "${DATA_BUCKET:?}" "${TEMP_BUCKET:?}" "${BQ_DATASET:?}"
LOCATION="${LOCATION:-EU}"

gcloud storage buckets create "gs://${DATA_BUCKET}" --project="${PROJECT_ID}" --location="${LOCATION}" || true
gcloud storage buckets create "gs://${TEMP_BUCKET}" --project="${PROJECT_ID}" --location="${LOCATION}" || true
bq --project_id="${PROJECT_ID}" --location="${LOCATION}" mk --dataset "${PROJECT_ID}:${BQ_DATASET}" || true
echo "Buckets and dataset ready. Remember: secrets/gcp-key.json (see secrets/README.md)"
