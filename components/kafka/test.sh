#!/usr/bin/env bash
# Smoke test: boot Kafka, check the topic exists, produce keyed messages from the host listener, read them
# back from inside the network, and check they survive a broker restart.
set -euo pipefail
cd "$(dirname "$0")"
TOPIC=${KAFKA_TOPIC:-health-events}
fail() { echo "FAIL: $*"; exit 1; }
DC=(docker compose -p hqs-kafka -f compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --wait --wait-timeout 120
K=/opt/kafka/bin

# 1. topic declared with 3 partitions
DESC=$("${DC[@]}" exec -T kafka $K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC") || fail "topic $TOPIC missing"
[ "$(echo "$DESC" | grep -c 'Partition: ')" = 3 ] || fail "expected 3 partitions: $DESC"

# 2. produce through the host listener (localhost:9094): what a replay from the host would use
printf 'u0001:{"n":1}\nu0002:{"n":2}\nu0001:{"n":3}\n' | "${DC[@]}" exec -T kafka $K/kafka-console-producer.sh \
  --bootstrap-server localhost:9094 --topic "$TOPIC" --property parse.key=true --property key.separator=: >/dev/null

# 3. read back (from the beginning) and check count and key
OUT=$("${DC[@]}" exec -T kafka $K/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$TOPIC" \
  --from-beginning --max-messages 3 --timeout-ms 20000 --property print.key=true 2>/dev/null)
[ "$(echo "$OUT" | grep -c '^u000')" = 3 ] || fail "did not read 3 keyed messages: $OUT"

# 4. durable across a broker restart
"${DC[@]}" restart kafka >/dev/null 2>&1; "${DC[@]}" up -d --wait --wait-timeout 120 kafka >/dev/null 2>&1
OUT=$("${DC[@]}" exec -T kafka $K/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$TOPIC" \
  --from-beginning --max-messages 3 --timeout-ms 20000 2>/dev/null)
[ "$(echo "$OUT" | grep -c 'n')" -ge 3 ] || fail "messages lost after a broker restart"

echo "ok: kafka KRaft up, topic '$TOPIC' (3 partitions), keyed messages in and out, survive restart"
