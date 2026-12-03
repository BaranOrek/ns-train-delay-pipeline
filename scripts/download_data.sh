#!/usr/bin/env bash
# Download the NS open data (Rijden de Treinen) used by both pipelines into data/raw/.
#   ./scripts/download_data.sh
# Optional overrides:
#   SERVICES_MONTH=2025-11 ./scripts/download_data.sh    # which monthly services file (default 2025-10)
#   DATA_DIR=/some/dir ./scripts/download_data.sh        # where to put the files (default data/raw)
# Files that already exist are skipped, so the script can be re-run safely.
#
# Layout (identical to the GCS bronze layer, so INPUT_BASE can point to either one):
#   <DATA_DIR>/services/services-<month>.csv
#   <DATA_DIR>/disruptions/disruptions-<year>.csv
#   <DATA_DIR>/stations/stations-2023-09.csv
#
# Source: https://www.rijdendetreinen.nl/en/open-data  (stations: CC0; please credit Rijden de Treinen)
set -euo pipefail

BASE="https://opendata.rijdendetreinen.nl/public"
MONTH="${SERVICES_MONTH:-2025-10}"
YEAR="${MONTH%%-*}"
OUT="${DATA_DIR:-data/raw}"
mkdir -p "$OUT/services" "$OUT/disruptions" "$OUT/stations"

fetch() {  # fetch <url> <destination>
  local url="$1" dest="$2"
  if [ -s "$dest" ]; then
    echo "skip (exists): $dest"
  else
    echo "downloading:   $url"
    curl -fL --retry 3 -o "$dest" "$url"
  fi
}

# 1) Train services: one row per stop, ~2 million rows per month (gzip -> csv, Spark cannot split .gz files)
if [ -s "$OUT/services/services-$MONTH.csv" ]; then
  echo "skip (exists): $OUT/services/services-$MONTH.csv"
else
  fetch "$BASE/services/services-$MONTH.csv.gz" "$OUT/services/services-$MONTH.csv.gz"
  gunzip -kf "$OUT/services/services-$MONTH.csv.gz"
fi

# 2) Disruptions of the same year
fetch "$BASE/disruptions/disruptions-$YEAR.csv" "$OUT/disruptions/disruptions-$YEAR.csv"

# 3) Stations (Dutch + international, so stops abroad can be joined too)
fetch "$BASE/stations/stations-2023-09.csv" "$OUT/stations/stations-2023-09.csv"

echo "Done. Files in $OUT:"
ls -lhR "$OUT" | grep -v '^total'
