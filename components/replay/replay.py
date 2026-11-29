"""Runs the generator and sends its events to Kafka, keyed by user_id (one user = one partition = one order).
Runs once per data volume: a marker in /state records what was sent, and a later start only reports it."""
import collections
import json
import os
import subprocess
import sys
from pathlib import Path

from confluent_kafka import Producer

MARK = Path("/state/replayed.json")
TOPIC = os.getenv("KAFKA_TOPIC", "health-events")


def report(counts):
    print("REPLAY_DONE " + " ".join(f"{k}={counts[k]}" for k in sorted(counts)), flush=True)


if MARK.exists():
    print("already replayed on this volume, skipping (down -v to start over)", flush=True)
    report(json.loads(MARK.read_text()))
    sys.exit(0)

cmd = [sys.executable, "generate.py", "--out", "-", "--users", os.getenv("GEN_USERS", "20"), "--days", os.getenv("GEN_DAYS", "14"),
       "--start", os.getenv("GEN_START", "2026-10-01"), "--seed", os.getenv("GEN_SEED", "42")]
print("generating: " + " ".join(cmd[3:]), flush=True)
gen = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
producer = Producer({"bootstrap.servers": "kafka:9092", "linger.ms": 50, "enable.idempotence": True})
counts, failed = collections.Counter(), []


def delivered(err, _msg):
    if err:
        failed.append(str(err))


for line in gen.stdout:
    e = json.loads(line)
    producer.produce(TOPIC, key=e["user_id"], value=line.strip(), on_delivery=delivered)
    counts[e["metric"]] += 1
    producer.poll(0)
if gen.wait() != 0:
    sys.exit("generator failed")
if producer.flush(60) or failed:
    sys.exit(f"delivery failed: {failed[:3]}")
MARK.write_text(json.dumps(counts))
print(f"sent {sum(counts.values())} events to '{TOPIC}'", flush=True)
report(counts)
