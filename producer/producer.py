"""Replay a CSV / JSON-lines / JSON-array file into a Kafka topic to simulate a live stream.

Runs on your laptop (not in a container):
    pip install -r producer/requirements.txt
    python producer/producer.py --file data/events.csv --topic events --rate 5 --timestamp-field event_ts_ms

--rate              messages per second (0 = as fast as possible)
--timestamp-field   overwrite this field with the CURRENT time in epoch ms, so replaying an old dataset still
                    produces "live" event times (windows and watermarks then behave as in a real stream)
--loop              replay the file forever
Adapted from DE2026/lab9/kafka-producer (hard-coded VM IP and Windows paths removed).
"""
import argparse
import csv
import json
import time

from kafka import KafkaProducer


def load_records(path):
    if path.endswith(".csv"):
        with open(path, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    with open(path, encoding="utf-8") as f:
        text = f.read().strip()
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", required=True)
    ap.add_argument("--topic", required=True)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--rate", type=float, default=5.0)
    ap.add_argument("--timestamp-field", default=None)
    ap.add_argument("--key-field", default=None, help="field used as Kafka message key (keeps a key in one partition)")
    ap.add_argument("--loop", action="store_true")
    args = ap.parse_args()

    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    records = load_records(args.file)
    print(f"Loaded {len(records)} records from {args.file}")
    delay = 1.0 / args.rate if args.rate > 0 else 0

    while True:
        for rec in records:
            if args.timestamp_field:
                rec[args.timestamp_field] = int(time.time() * 1000)
            key = str(rec[args.key_field]).encode() if args.key_field else None
            producer.send(args.topic, key=key, value=json.dumps(rec).encode("utf-8"))
            print("sent:", rec)
            if delay:
                time.sleep(delay)
        producer.flush()
        if not args.loop:
            break


if __name__ == "__main__":
    main()
