"""Publish the Friday event log to Kafka topic 'pos-events' in arrival order (run on the Mac).
    pip install confluent-kafka
    python docker/kafka_producer.py --speed 600     # 600x real time: 12 hours in about 72 seconds
"""
import argparse
import glob
import json
import time
from pathlib import Path

from confluent_kafka import Producer

ap = argparse.ArgumentParser()
ap.add_argument("--speed", type=float, default=600)
ap.add_argument("--bootstrap", default="localhost:29092")
args = ap.parse_args()
p = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})
root = Path(__file__).resolve().parents[1] / "data" / "streaming" / "event_log"
events = [json.loads(l) for f in sorted(glob.glob(str(root / "*.json"))) for l in open(f)]
events.sort(key=lambda e: e["arrival_ts"])
t0_event, t0_wall = time.mktime(time.strptime(events[0]["arrival_ts"], "%Y-%m-%d %H:%M:%S")), time.time()
for i, e in enumerate(events):
    due = (time.mktime(time.strptime(e["arrival_ts"], "%Y-%m-%d %H:%M:%S")) - t0_event) / args.speed
    wait = due - (time.time() - t0_wall)      # computed once: re-reading the clock could make it negative
    if wait > 0:
        time.sleep(wait)
    p.produce("pos-events", key=e["venue_id"], value=json.dumps(e))
    if i % 2000 == 0:
        p.poll(0)
        print(f"{i:>6} events sent · arrival time {e['arrival_ts']}")
p.flush()
print(f"done: {len(events)} events")
