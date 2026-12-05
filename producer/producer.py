"""Replay a CSV / JSON-lines / JSON-array file into a Kafka topic to simulate a live stream.

Runs on your laptop (not in a container):
    pip install -r producer/requirements.txt
    python producer/producer.py --file data/stream/stops-2025-10-14.jsonl --topic ns-stops --speedup 60

Pacing (pick one):
--speedup N         replay in "data time": N seconds of event time per wall-clock second (60 = one minute of
                    train traffic per second). Needs --pace-field (default event_ts_ms). Event times in the file are
                    kept as they are, so windows and watermarks work on the original timestamps.
--rate              messages per second (0 = as fast as possible); used when --speedup is not given

--timestamp-field   overwrite this field with the CURRENT time in epoch ms (fake "live" event times). Not used for
                    the NS data: the real event times are what the windows are computed on.
--loop              replay the file forever
Adapted from DE2026/lab9/kafka-producer (hard-coded VM IP and Windows paths removed, --speedup added).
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
    ap.add_argument("--speedup", type=float, default=None, help="event-time seconds per wall-clock second")
    ap.add_argument("--pace-field", default="event_ts_ms", help="epoch-ms field that --speedup follows")
    ap.add_argument("--timestamp-field", default=None)
    ap.add_argument("--key-field", default=None, help="field used as Kafka message key (keeps a key in one partition)")
    ap.add_argument("--progress-every", type=int, default=500, help="print a progress line every N messages")
    ap.add_argument("--loop", action="store_true")
    args = ap.parse_args()

    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    records = load_records(args.file)
    print(f"Loaded {len(records)} records from {args.file}")
    delay = 1.0 / args.rate if args.rate > 0 else 0

    while True:
        start_wall = time.time()
        first_ts = float(records[0][args.pace_field]) if args.speedup else 0.0
        for i, rec in enumerate(records, start=1):
            if args.timestamp_field:
                rec[args.timestamp_field] = int(time.time() * 1000)
            if args.speedup:
                # wait until this record's turn; never sleep for records that are already due (out-of-order ones)
                due = start_wall + (float(rec[args.pace_field]) - first_ts) / 1000.0 / args.speedup
                wait = due - time.time()
                if wait > 0:
                    time.sleep(wait)
            elif delay:
                time.sleep(delay)
            key = str(rec[args.key_field]).encode() if args.key_field else None
            producer.send(args.topic, key=key, value=json.dumps(rec).encode("utf-8"))
            if i % args.progress_every == 0 or i == len(records):
                print(f"sent {i}/{len(records)}  last: {rec}")
        producer.flush()
        if not args.loop:
            break


if __name__ == "__main__":
    main()
