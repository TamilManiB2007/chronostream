#!/usr/bin/env bash
# Full-system exactly-once test: real Kafka, real traffic, real node, killed with SIGKILL
# several times while ingesting. Passes only if storage ends up with every produced message
# exactly once, AND every stored metric window equals a recomputation from the stored logs
# (each event counted exactly once in exactly one window, across all the crashes), AND the
# alerts equal those of a second, never-crashed node replaying the same Kafka data, AND every
# stored alert reached the alerts topic (outbox delivery, ADR-005).
#
#   scripts/e2e-crash-test.sh [build_dir] [kills] [rate] [duration_s]
set -euo pipefail
cd "$(dirname "$0")/.."
BUILD="${1:-build/release}"; KILLS="${2:-5}"; RATE="${3:-30000}"; DURATION="${4:-75}"
TOPIC="e2e.crash.$(date +%s)"; ALERTS="$TOPIC.alerts"; DATA="$(mktemp -d)/data"; REF="$(mktemp -d)/ref"; LOG="$(mktemp -d)"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

echo "topic=$TOPIC data=$DATA kills=$KILLS rate=$RATE/s duration=${DURATION}s"
# Incidents start after the detector's 30 s warm-up.
"$BUILD/chrono-loadgen" --topic "$TOPIC" --rate "$RATE" --duration "$DURATION" --seed 11 \
  --incident payments:latency_spike:40:10:6 --incident checkout:error_surge:52:8:20 --incident auth:traffic_drop:63:6:0 \
  >"$LOG/loadgen.log" 2>&1 &
LOADGEN=$!

start_node() { "$BUILD/chronostreamd" --topic "$TOPIC" --group "e2e-$TOPIC" --alerts-topic "$ALERTS" --data-dir "$DATA" --retention-hours 0 >>"$LOG/node.log" 2>&1 & echo $!; }

for i in $(seq 1 "$KILLS"); do
  NODE=$(start_node)
  sleep "$(( (RANDOM % 4) + 2 ))"
  kill -9 "$NODE"; wait "$NODE" 2>/dev/null || true
  echo "kill $i: node killed with SIGKILL"
done

wait "$LOADGEN"
SENT=$(grep -oE "done: sent=[0-9]+" "$LOG/loadgen.log" | grep -oE "[0-9]+$")
echo "loadgen finished: sent=$SENT"

NODE=$(start_node)
# Wait until storage holds every message (read-only opens see the live database).
for _ in $(seq 1 180); do
  sleep 1
  STORED=$("$BUILD/chrono-query" --data-dir "$DATA" --topic "$TOPIC" --verify 2>/dev/null | grep -oE "total records: [0-9]+" | grep -oE "[0-9]+$" || echo 0)
  [ "$STORED" = "$SENT" ] && break
done
kill -TERM "$NODE"; wait "$NODE" 2>/dev/null || true

echo "--- verify ---"
"$BUILD/chrono-query" --data-dir "$DATA" --topic "$TOPIC" --verify | tee "$LOG/verify.txt"
STORED=$(grep -oE "total records: [0-9]+" "$LOG/verify.txt" | grep -oE "[0-9]+$")
echo "--- verify metrics ---"
"$BUILD/chrono-query" --data-dir "$DATA" --verify-metrics | tee "$LOG/verify-metrics.txt" | tail -2
echo "--- alerts: crashed node vs a never-crashed node on the same Kafka data ---"
"$BUILD/chronostreamd" --topic "$TOPIC" --group "e2e-ref-$TOPIC" --alerts-topic "" --data-dir "$REF" --retention-hours 0 \
  --exit-after "$SENT" --quiet >"$LOG/ref.log" 2>&1
"$BUILD/chrono-query" --data-dir "$DATA" --alerts --json | sort >"$LOG/alerts-crashed.json"
"$BUILD/chrono-query" --data-dir "$REF" --alerts --json | sort >"$LOG/alerts-reference.json"
FIRED=$(grep -c '"state":"firing"' "$LOG/alerts-crashed.json" || true)
ALERTS_OK=no
if [ "$FIRED" -ge 3 ] && cmp -s "$LOG/alerts-crashed.json" "$LOG/alerts-reference.json"; then ALERTS_OK=yes; fi
echo "alerts stored: $(wc -l <"$LOG/alerts-crashed.json") (firing: $FIRED); identical to reference: $ALERTS_OK"
grep -oE '"explanation":"[^"]*"' "$LOG/alerts-crashed.json" | cut -d'"' -f4 | sed 's/^/  /'

# Every stored alert must have reached Kafka (possibly more than once: consumers dedupe by id).
timeout 30 "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server localhost:9092 --topic "$ALERTS" \
  --from-beginning --timeout-ms 8000 2>/dev/null | grep -oE '"id":"[^"]*","state":"[a-z]*"' | sort -u >"$LOG/kafka-ids.txt" || true
grep -oE '"id":"[^"]*","state":"[a-z]*"' "$LOG/alerts-crashed.json" | sort -u >"$LOG/stored-ids.txt"
MISSING=$(comm -23 "$LOG/stored-ids.txt" "$LOG/kafka-ids.txt" | wc -l)
echo "alerts published to $ALERTS: $(wc -l <"$LOG/kafka-ids.txt") distinct; stored but never published: $MISSING"

echo "sent=$SENT stored=$STORED"
if [ "$SENT" = "$STORED" ] && grep -q "result: PASS" "$LOG/verify.txt" && grep -q "result: PASS" "$LOG/verify-metrics.txt" \
   && [ "$ALERTS_OK" = yes ] && [ "$MISSING" = 0 ]; then
  echo "E2E CRASH TEST: PASS"
else
  echo "E2E CRASH TEST: FAIL (logs in $LOG)"; exit 1
fi
