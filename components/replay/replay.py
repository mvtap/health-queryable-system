"""Runs the generator and sends its events to Kafka, keyed by user_id (one user = one partition = one order).
Runs once per data volume: a marker in /state records what was sent, and a later start only reports it.
Device mode (REPLAY_APPEND=1, scripts/device.sh): adds data to a running stack without the marker, one event at a time at
REPLAY_RATE events per second (0 = as fast as possible), like a device sending as it measures."""
import collections
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

MARK = Path("/state/replayed.json")
TOPIC = os.getenv("KAFKA_TOPIC", "health-events")
APPEND = os.getenv("REPLAY_APPEND") == "1"
RATE = float(os.getenv("REPLAY_RATE", "0"))


def report(counts):
    print("REPLAY_DONE " + " ".join(f"{k}={counts[k]}" for k in sorted(counts)), flush=True)


if MARK.exists() and not APPEND:
    print("already replayed on this volume, skipping (down -v to start over)", flush=True)
    report(json.loads(MARK.read_text()))
    sys.exit(0)

cmd = [sys.executable, "generate.py", "--out", "-", "--users", os.getenv("GEN_USERS", "20"), "--days", os.getenv("GEN_DAYS", "14"),
       "--start", os.getenv("GEN_START", "2026-10-01"), "--seed", os.getenv("GEN_SEED", "42"),
       "--first-user", os.getenv("GEN_FIRST_USER", "1")]
print("generating: " + " ".join(cmd[3:]), flush=True)
gen = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
producer = Producer({"bootstrap.servers": "kafka:9092", "linger.ms": 50, "enable.idempotence": True})
counts, failed = collections.Counter(), []


def delivered(err, _msg):
    if err:
        failed.append(str(err))


# A failed run exits non-zero without the marker. A partial send is already in the topic, so the message says to wipe.
RETRY = "the topic may hold a partial send: run `docker compose down -v` before retrying"
for line in gen.stdout:
    e = json.loads(line)
    while True:
        try:
            producer.produce(TOPIC, key=e["user_id"], value=line.strip(), on_delivery=delivered)
            break
        except BufferError:  # local queue full: let it drain, then retry
            producer.poll(1)
    counts[e["metric"]] += 1
    producer.poll(0)
    if RATE:
        time.sleep(1 / RATE)
        if sum(counts.values()) % 100 == 0:
            print(f"sent {sum(counts.values())} events", flush=True)
if gen.wait() != 0:
    sys.exit(f"generator failed; {RETRY}")
if producer.flush(60) or failed:
    sys.exit(f"delivery failed: {failed[:3]}; {RETRY}")
if not APPEND:
    MARK.write_text(json.dumps(counts))
print(f"sent {sum(counts.values())} events to '{TOPIC}'", flush=True)
report(counts)
