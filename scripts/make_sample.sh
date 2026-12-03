#!/usr/bin/env bash
# Build the small sample committed to the repo (data/sample/) from the full files in data/raw/.
# Lets a reviewer run the pipelines without downloading ~300 MB. Re-run only if the raw files change.
#   ./scripts/make_sample.sh
# Same folder layout as data/raw and the GCS bronze layer.
set -euo pipefail

RAW="${DATA_DIR:-data/raw}"
SAMPLE="data/sample"
MONTH="${SERVICES_MONTH:-2025-10}"
YEAR="${MONTH%%-*}"
mkdir -p "$SAMPLE/services" "$SAMPLE/disruptions" "$SAMPLE/stations"

# services: header + first 5000 stops
head -n 5001 "$RAW/services/services-$MONTH.csv" > "$SAMPLE/services/services-$MONTH.csv"

# disruptions: header + the disruptions that start or end in the sampled month (so the join has matches)
{ head -n 1 "$RAW/disruptions/disruptions-$YEAR.csv"; grep -E ",\"$MONTH-[0-9]{2} " "$RAW/disruptions/disruptions-$YEAR.csv" || true; } \
  > "$SAMPLE/disruptions/disruptions-$YEAR.csv"

# stations: tiny, copied completely
cp "$RAW/stations/stations-2023-09.csv" "$SAMPLE/stations/stations-2023-09.csv"

wc -l "$SAMPLE"/*/*.csv
