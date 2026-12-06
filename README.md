# NS Train Punctuality: batch and stream data pipelines

Data Engineering 2026, Assignment 2. Two Spark pipelines on the open data of the Dutch railways (Rijden de Treinen),
running on a container-based Big Data architecture (Spark, Kafka, Google Cloud Storage, BigQuery).

| Pipeline | Type | Goal |
|---|---|---|
| `pipelines/batch_pipeline.py` | Spark batch | Historical punctuality analysis of one month (October 2025, 1.95 million train stops): which Dutch stations are the worst per day, and how much do cancellations and delays increase while a disruption is active |
| `pipelines/stream_pipeline.py` | Spark Structured Streaming | Live delay monitor: replayed train stops flow through Kafka, are aggregated per station in 5-minute event-time windows, and stations with an average delay above 5 minutes raise an alert |

## Architecture

Microsoft Big Data Architecture (as in the labs), with Docker Compose instead of VMs.

```
                      batch                                                      serving
 CSV files (bronze) ---------> batch_pipeline.py (Spark) --> silver (parquet) --> gold --> BigQuery --+
 local data/raw | gs://.../bronze          |                 data/out | GCS       tables              |
                                           +-- stations_clean (static reference data) ---+            +--> Looker Studio
                                                                                          |            |    dashboard
 stops JSONL --> producer.py --> Kafka (ns-stops) --> stream_pipeline.py (Spark) ---------+--> BigQuery -+
 (replay, --speedup)                                  5-min windows, watermark, alert      views
```

- **Spark standalone cluster** (master, 2 workers) and a driver container with Jupyter, **Kafka** (KRaft), all started by `docker-compose.yml`.
- **Bronze** = raw CSV (local `data/raw`, committed `data/sample`, or `gs://<bucket>/bronze`). **Silver** = typed, cleaned parquet.
  **Gold** = KPI tables. Gold goes to local parquet, GCS, or BigQuery, selected by `OUTPUT_TARGET`.
- The stream pipeline joins its events with the silver stations table written by the batch pipeline (stream-static join).
- BigQuery views (`sql/views.sql`) are the serving layer for the Looker Studio dashboard.

## The data

Source: [Rijden de Treinen open data](https://www.rijdendetreinen.nl/en/open-data) (stations: CC0; credit Rijden de Treinen).

| Data | File | Size | Content |
|---|---|---|---|
| Services | `services-2025-10.csv` | ~282 MB, 1.95 million rows | One row per station stop: planned arrival/departure, delay (min), cancellation |
| Disruptions | `disruptions-2025.csv` | ~2 MB, ~6,700 rows | Announced disruptions: cause, affected stations, start and end |
| Stations | `stations-2023-09.csv` | ~63 KB, ~590 rows | Dutch and international stations: code, type, country, coordinates |

The same folder layout (`services/`, `disruptions/`, `stations/`) is used locally and in GCS, so `INPUT_BASE` in `.env` switches
the source without code changes: `/home/jovyan/data/raw` (full data), `/home/jovyan/data/sample` (~1 MB sample in the repo),
or `gs://<DATA_BUCKET>/bronze`.

## Quick start (local, no GCP needed)

Requirements: Docker Desktop (about 8 GB memory), Python 3.11, curl.

```bash
make local-dev      # venv, .env, data download, containers, Kafka topic
make batch          # batch pipeline, results in data/out/
make stream-demo    # prepares the stream sample and prints the two commands for the live demo
```

Without `make`:

```bash
./scripts/setup_venv.sh && source .venv/bin/activate
cp .env.example .env                               # local mode by default
./scripts/download_data.sh                         # or use data/sample via INPUT_BASE
docker compose up -d --build
OUTPUT_TARGET=local ./scripts/submit.sh batch_pipeline.py
```

Stream demo (the batch must have run once, it writes the stations table the stream joins with). Start the stream first, then the producer:

```bash
python scripts/prepare_stream_sample.py                                   # 14 Oct 2025, 07:00-10:00 (event time)
python producer/kafkaadmin.py create ns-stops
OUTPUT_TARGET=local ./scripts/submit.sh stream_pipeline.py --sink console  # terminal 1
python producer/producer.py --file data/stream/stops-2025-10-14.jsonl --topic ns-stops --speedup 60   # terminal 2
```

`--speedup 60` replays one minute of event time per second (about 3 minutes in total). Interfaces: Spark master `http://localhost:8080`,
Jupyter `http://localhost:8888`, running application `http://localhost:4040`.

## Run on GCP (BigQuery and Looker Studio)

1. Create the buckets and the BigQuery dataset: `source .env && ./scripts/gcp_setup.sh`, and a service-account key in `secrets/gcp-key.json` (see `secrets/README.md`).
2. Upload the CSV files to `gs://<DATA_BUCKET>/bronze/{services,disruptions,stations}/` (optional, only to read from GCS).
3. `OUTPUT_TARGET=bigquery ./scripts/submit.sh batch_pipeline.py` writes silver to GCS and the gold tables to BigQuery.
4. `./scripts/submit.sh stream_pipeline.py --sink bigquery`, then the producer. The table `ns_stream_station_window` fills.
5. Run `sql/views.sql` once in the BigQuery console, then connect Looker Studio to the dataset.

`OUTPUT_TARGET` and `INPUT_BASE` can be given per run in front of `scripts/submit.sh`; otherwise the values from `.env` apply.

## What the pipelines do

### Batch pipeline

1. **Bronze to silver** (explicit schemas, Lecture 7 data quality: uniqueness, completeness, validity, consistency).
   - `clean_services`: parse timestamps (invalid becomes NULL, no job failure), deduplicate stop ids, validate keys, times and delay range,
     set the delay of cancelled stops to NULL (the file stores 0), flag replacement buses.
   - `clean_disruptions`: deduplicate, validate start/end, recompute the duration, split the affected station codes into an array.
   - `clean_stations`: normalise codes, remove duplicates and rows without coordinates.
   - A data quality report (`dq_report`) with one row per rule and the number of affected rows is written next to the silver tables.
2. **Integration** (`build_enriched_stops`): remove replacement buses, left join stations (broadcast), explode disruptions by station,
   range join (stop time between disruption start and end), pick the longest overlapping disruption per stop.
3. **Gold** (`build_gold_tables`):

| Table | Grain | Content |
|---|---|---|
| `ns_station_daily` | station x day | stops, cancelled stops, avg/max delay, % delayed (>= 3 min), % cancelled; all countries |
| `ns_worst_stations_daily` | day x rank | the 5 Dutch stations with the highest average delay per day (at least 50 stops that day) |
| `ns_disruption_impact` | disruption cause | stops, avg delay, % cancelled, difference to stops without an active disruption; Dutch stops only |

### Stream pipeline

Kafka topic `ns-stops` -> parse JSON, event time (planned time + delay) -> streaming data quality -> stream-static join with the stations table ->
watermark (10 minutes) and 5-minute tumbling window per station -> stops, cancelled stops, avg/max delay, `alert`
(average delay above 5 minutes and at least 3 stops) -> `ns_stream_station_window` in BigQuery (append, one row per window update with `processed_at`).
The views `ns_stream_station_latest` (newest row per window and station) and `ns_stream_network_window` (one row per window for the whole network) feed the dashboard.

## Results of a full run (October 2025)

- 1,952,924 service rows read, 88,721 replacement-bus stops removed, 1,864,203 train stops in gold; 88,333 of them during an active disruption.
- The source data is clean (duplicates, missing keys and invalid delays: 0). The real findings are 115,559 cancelled stops with a stored delay of 0,
  the replacement buses, mixed UTC offsets (clock change on 26 October), 60 train stops whose station code is not in the stations file, and 2 disruptions without an end time.
- Stops during a disruption are cancelled far more often than the baseline (4.8%): accidents 64%, external causes 41%, infrastructure 35%.
  The average delay increases by 0.7 to 2.9 minutes. These are associations, not proof of causation.
- Stream: 11,018 events (14 Oct 2025, 07:00-10:00) produce 36 five-minute windows; 17 station windows raised an alert.

## Configuration (`.env`)

| Variable | Meaning |
|---|---|
| `PROJECT_ID`, `DATA_BUCKET`, `TEMP_BUCKET`, `BQ_DATASET` | GCP project, data lake bucket, BigQuery staging bucket, BigQuery dataset |
| `OUTPUT_TARGET` | `local` (parquet in `data/out/`), `gcs`, or `bigquery` |
| `INPUT_BASE` | where the source CSV files are read from (see above) |
| `WORKER_CORES`, `WORKER_MEMORY` | resources per Spark worker (2 x 2 cores let a batch and a stream job run together) |

## Repository layout

| Path | What |
|---|---|
| `docker-compose.yml`, `deployment/` | Spark master and workers, Jupyter driver with the BigQuery, GCS and Kafka connectors, Kafka |
| `pipelines/common.py` | Spark session, GCS/BigQuery configuration, read and write helpers shared by both pipelines |
| `pipelines/batch_pipeline.py`, `pipelines/stream_pipeline.py` | the two pipelines |
| `producer/` | replay producer (`--speedup`), Kafka topic admin, consumer |
| `scripts/` | data download and sample, stream sample preparation, `submit.sh`, GCP setup, venv setup |
| `sql/views.sql` | BigQuery views for the dashboard |
| `data/sample/` | small sample of the three sources (the full data is downloaded) |
| `Makefile` | `make local-dev`, `make batch`, `make stream-demo` |

## Versions

Spark 4.2.0 (`apache/spark:4.2.0`, driver `quay.io/jupyter/all-spark-notebook:spark-4.2.0`), worker Python 3.13.17, Kafka 4.4.0,
connectors: BigQuery 0.43.1, GCS hadoop3-2.2.31, `spark-sql-kafka-0-10_2.13:4.2.0`. Host: Python 3.11 with `kafka-python==3.0.13`.
Driver and worker must have the same Python minor version.

## Known limitations

- The stream runs in `update` output mode, so a window can be written several times; the BigQuery views keep the newest row.
  Streaming deduplication was left out because Spark only supports several stateful operators in append mode.
- The stream needs the stations table from a previous batch run.
- Alert thresholds (5 minutes, 3 stops), the 3-minute delay threshold and the 50-stops ranking filter are chosen values, not NS definitions.
- The stream demo replays one day slice of the monthly file; it is a simulation of a live feed.
- Kafka offsets and Spark checkpoints are tied together: after changing the stream schema, delete `checkpoint/stream_*`.
- `make local-dev` combines the documented steps; it was not run end to end, and not from a completely clean machine.

## Credits

Data: Rijden de Treinen. Infrastructure files (`docker-compose.yml`, `deployment/`, parts of `producer/`) are derived from the DE 2026 lab material;
the pipelines, scripts and SQL in this repository were written for this assignment.
