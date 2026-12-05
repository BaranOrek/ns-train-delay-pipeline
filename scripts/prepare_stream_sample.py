"""Turn one slice of the NS services CSV into a JSON-lines file that producer/producer.py can replay into Kafka.

Plain Python only (csv / json / datetime): this is data preparation for the *simulated* stream, not a pipeline.
All real processing (parsing, windows, joins, aggregation) happens in pipelines/stream_pipeline.py with Spark.

    python scripts/prepare_stream_sample.py                                   # 2025-10-14, events 07:00-10:00 Amsterdam time
    python scripts/prepare_stream_sample.py --date 2025-10-14 --from-hour 6 --to-hour 12
    python scripts/prepare_stream_sample.py --file data/sample/services/services-2025-10.csv --date 2025-10-01 \
        --from-hour 0 --to-hour 24 --out data/stream/stops-sample.jsonl

One JSON message = one stop of one train service:
    stop_id, station_code, service_type, delay_min (null if cancelled), cancelled, event_ts_ms

Event time model (important for windows and watermarks):
    event_ts_ms = planned time + delay      -> the moment the train actually arrived (cancelled: planned time)
    Lines are sorted by event_ts_ms, then every line gets a random 0..--disorder-min minute offset on its sort key.
    So messages arrive slightly out of order (as in a real network) and the watermark has something to do,
    but the lateness stays small enough that a 10 minute watermark drops nothing. Lower the watermark in the demo
    to show late events being dropped.
"""
import argparse
import csv
import json
import os
import random
from datetime import date as Date, datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Europe/Amsterdam")
MAX_DELAY_MIN = 1440            # same validity rule as the batch pipeline


def parse_ts(value):
    """RFC 3339 string with offset -> aware datetime, or None when empty / malformed."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def to_int(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def build_events(path, date, from_hour, to_hour):
    stats = {"rows_scanned": 0, "bus": 0, "no_time": 0, "bad_key": 0, "bad_delay": 0, "outside_hours": 0}
    events = []
    day = Date.fromisoformat(date)
    # a service date also holds stops after midnight, and the previous service date can run into this morning
    service_dates = {(day + timedelta(days=d)).isoformat() for d in (-1, 0, 1)}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["Service:Date"] not in service_dates:
                continue
            stats["rows_scanned"] += 1

            service_type = row["Service:Type"]
            if "bus ipv trein" in service_type.lower():          # replacement buses are not trains
                stats["bus"] += 1
                continue

            planned = parse_ts(row["Stop:Arrival time"]) or parse_ts(row["Stop:Departure time"])
            if planned is None:
                stats["no_time"] += 1
                continue

            stop_id = to_int(row["Stop:RDT-ID"])
            station_code = row["Stop:Station code"].strip().upper()
            if stop_id is None or not station_code:
                stats["bad_key"] += 1
                continue

            cancelled = row["Stop:Arrival cancelled"] == "true" or row["Stop:Departure cancelled"] == "true"
            delay = to_int(row["Stop:Arrival delay"])
            if delay is None:
                delay = to_int(row["Stop:Departure delay"])
            if cancelled:
                delay = None                                      # the file stores 0, there is no real delay
            elif delay is None or delay < 0 or delay > MAX_DELAY_MIN:
                stats["bad_delay"] += 1
                continue

            planned_ms = int(planned.timestamp() * 1000)
            event_ms = planned_ms + (delay or 0) * 60_000

            # Select on EVENT time (planned + delay), the time the windows are built on. Selecting on planned time
            # would leave the first windows without the trains that were planned earlier but arrive late.
            local = datetime.fromtimestamp(event_ms / 1000, TZ)
            if local.date().isoformat() != date or not (from_hour <= local.hour < to_hour):
                stats["outside_hours"] += 1
                continue
            events.append({
                "stop_id": stop_id,
                "station_code": station_code,
                "service_type": service_type,
                "delay_min": delay,
                "cancelled": cancelled,
                "event_ts_ms": event_ms,
            })
    return events, stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default="data/raw/services/services-2025-10.csv")
    ap.add_argument("--date", default="2025-10-14", help="service date (YYYY-MM-DD); 2025-10-14 is a normal Tuesday")
    ap.add_argument("--from-hour", type=int, default=7, help="first event hour (Amsterdam time), inclusive")
    ap.add_argument("--to-hour", type=int, default=10, help="last event hour (Amsterdam time), exclusive")
    ap.add_argument("--disorder-min", type=float, default=2.0, help="max random sort offset per message, in minutes")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=None, help="default: data/stream/stops-<date>.jsonl")
    args = ap.parse_args()

    out = args.out or f"data/stream/stops-{args.date}.jsonl"
    events, stats = build_events(args.file, args.date, args.from_hour, args.to_hour)
    if not events:
        raise SystemExit(f"No events for {args.date} {args.from_hour}-{args.to_hour}h in {args.file}. Stats: {stats}")

    rng = random.Random(args.seed)
    jitter_ms = args.disorder_min * 60_000
    events.sort(key=lambda e: e["event_ts_ms"] + rng.uniform(0, jitter_ms))

    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")

    running_max, out_of_order = 0, 0
    for e in events:
        if e["event_ts_ms"] < running_max:
            out_of_order += 1
        running_max = max(running_max, e["event_ts_ms"])
    first = datetime.fromtimestamp(min(e["event_ts_ms"] for e in events) / 1000, TZ)
    last = datetime.fromtimestamp(max(e["event_ts_ms"] for e in events) / 1000, TZ)
    delays = [e["delay_min"] for e in events if e["delay_min"] is not None]

    print(f"wrote {len(events)} events -> {out}")
    print(f"  skipped: {stats}")
    print(f"  event time span: {first:%Y-%m-%d %H:%M} .. {last:%Y-%m-%d %H:%M} (Amsterdam)")
    print(f"  cancelled: {sum(e['cancelled'] for e in events)}, avg delay: {sum(delays) / max(len(delays), 1):.2f} min, "
          f"max delay: {max(delays, default=0)} min")
    print(f"  out-of-order messages (event time behind the latest seen): {out_of_order}")
    print(f"  distinct stations: {len({e['station_code'] for e in events})}")


if __name__ == "__main__":
    main()
