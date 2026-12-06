# One-command local setup and runs. Needs: Docker Desktop (running), Python 3.11, curl.
#
#   make local-dev     everything up to a ready cluster: venv, .env, data, containers, Kafka topic
#   make batch         batch pipeline on the local data, results in data/out/ (no GCP needed)
#   make stream-demo   prepare the stream sample, then print the two commands for the live demo
#   make down          stop the containers
#
# Writing to BigQuery instead of local files: set OUTPUT_TARGET=bigquery in .env (needs GCP, see README).
.PHONY: local-dev venv env data up wait topic batch stream-data stream-demo down

PY := .venv/bin/python
TOPIC := ns-stops

local-dev: venv env data up wait topic
	@echo ""
	@echo "Ready. Spark master http://localhost:8080 | Jupyter http://localhost:8888"
	@echo "Next: make batch      (then see README for the stream demo)"

venv:
	@[ -d .venv ] || ./scripts/setup_venv.sh

env:
	@[ -f .env ] || (cp .env.example .env && echo "Created .env from .env.example (local mode: OUTPUT_TARGET=local)")

data:
	./scripts/download_data.sh

up:
	docker compose up -d --build

# wait until the driver container reports healthy (the Spark connectors are downloaded on its first start)
wait:
	@echo "Waiting for spark-driver-app to become healthy ..."
	@for i in $$(seq 1 60); do \
		status=$$(docker inspect -f '{{.State.Health.Status}}' spark-driver-app 2>/dev/null || echo starting); \
		[ "$$status" = "healthy" ] && echo "spark-driver-app is healthy" && exit 0; \
		sleep 5; \
	done; echo "spark-driver-app is not healthy after 5 minutes: docker logs spark-driver-app" && exit 1

# Kafka needs a few seconds after the container starts, so retry
topic:
	@for i in $$(seq 1 12); do \
		$(PY) producer/kafkaadmin.py list 2>/dev/null | grep -q "$(TOPIC)" && echo "Kafka topic $(TOPIC) ready" && exit 0; \
		$(PY) producer/kafkaadmin.py create $(TOPIC) >/dev/null 2>&1 && echo "Kafka topic $(TOPIC) created" && exit 0; \
		sleep 5; \
	done; echo "Could not create topic $(TOPIC): check 'docker compose ps' and '$(PY) producer/kafkaadmin.py list'" && exit 1

batch:
	OUTPUT_TARGET=local ./scripts/submit.sh batch_pipeline.py

stream-data:
	$(PY) scripts/prepare_stream_sample.py

stream-demo: stream-data
	@echo ""
	@echo "Terminal 1 (start first):  OUTPUT_TARGET=local ./scripts/submit.sh stream_pipeline.py --sink console"
	@echo "Terminal 2:                source .venv/bin/activate && python producer/producer.py --file data/stream/stops-2025-10-14.jsonl --topic $(TOPIC) --speedup 60"
	@echo "(The stream reads the stations table that the batch pipeline writes: run 'make batch' once first.)"

down:
	docker compose down
