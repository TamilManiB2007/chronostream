#!/usr/bin/env bash
# Two-node test on real Kafka: a second node joins (partitions split), then the first node
# leaves, gracefully or by SIGKILL. Each node has its own RocksDB (ADR-002).
#
#   scripts/two-node-test.sh [build_dir] [graceful|crash] [rate] [duration_s]
#
# graceful: the stores together must hold every offset exactly once.
# crash:    the stores together must hold every offset at least once; duplicates (messages
#           the dead node stored after its last Kafka offset commit) are counted.
set -euo pipefail
cd "$(dirname "$0")/.."
BUILD="${1:-build/release}"; MODE="${2:-graceful}"; RATE="${3:-20000}"; DURATION="${4:-90}"
TOPIC="two.node.$MODE.$(date +%s)"; WORK="$(mktemp -d)"; GROUP="g-$TOPIC"
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
echo "mode=$MODE topic=$TOPIC rate=$RATE/s duration=${DURATION}s work=$WORK"

node() {  # name
  "$BUILD/chronostreamd" --topic "$TOPIC" --group "$GROUP" --alerts-topic "" --http-port -1 \
    --data-dir "$WORK/$1" --retention-hours 0 >"$WORK/$1.log" 2>&1 &
  echo $!
}

"$BUILD/chrono-loadgen" --topic "$TOPIC" --rate "$RATE" --duration "$DURATION" --seed 5 >"$WORK/loadgen.log" 2>&1 &
LOADGEN=$!
A=$(node a); echo "t=0   node a started"
sleep 15; B=$(node b); echo "t=15  node b started (partitions are split)"
sleep 35
if [ "$MODE" = crash ]; then kill -9 "$A"; echo "t=50  node a SIGKILLed"; else kill -INT "$A"; echo "t=50  node a stopped gracefully"; fi
wait "$A" 2>/dev/null || true
wait "$LOADGEN"
SENT=$(grep -oE "done: sent=[0-9]+" "$WORK/loadgen.log" | grep -oE "[0-9]+$")
echo "loadgen finished: sent=$SENT"

# Wait until the two stores together cover every offset (read-only opens see live data).
for _ in $(seq 1 120); do
  sleep 1
  "$BUILD/chrono-query" --data-dir "$WORK/b" --also-data-dir "$WORK/a" --topic "$TOPIC" --verify >"$WORK/union.txt" 2>/dev/null || true
  TOTAL=$(grep -oE "union: offsets=[0-9]+" "$WORK/union.txt" | grep -oE "[0-9]+$" || echo 0)
  MISSING=$(grep -oE "union: offsets=[0-9]+ missing=[0-9]+" "$WORK/union.txt" | grep -oE "[0-9]+$" || echo 1)
  [ "$TOTAL" = "$SENT" ] && [ "$MISSING" = 0 ] && break
done
kill -INT "$B"; wait "$B" 2>/dev/null || true

echo "--- per-second stored rate of each node while both were up (t=20..45 s) ---"
for n in a b; do
  off=0; [ $n = b ] && off=15
  rates=$(sed -nE 's/^t= *([0-9.]+)s consumed=[0-9]+\/s stored=([0-9]+)\/s.*/\1 \2/p' "$WORK/$n.log" \
          | awk -v off=$off '$1+off>=20 && $1+off<=45 {s+=$2; c++} END{printf "%d", c ? s/c : 0}')
  echo "node $n: mean ${rates} events/s stored"
done
echo "--- union of both stores ---"
"$BUILD/chrono-query" --data-dir "$WORK/b" --also-data-dir "$WORK/a" --topic "$TOPIC" --verify | tee "$WORK/union.txt" || true
MISSING=$(grep -oE "union: offsets=[0-9]+ missing=[0-9]+" "$WORK/union.txt" | grep -oE "[0-9]+$")
DUPS=$(grep -oE "duplicated=[0-9]+ beyond" "$WORK/union.txt" | grep -oE "[0-9]+" | head -1)
TOTAL=$(grep -oE "union: offsets=[0-9]+" "$WORK/union.txt" | grep -oE "[0-9]+$")
echo "sent=$SENT offsets=$TOTAL missing=$MISSING duplicated=$DUPS"
if [ "$TOTAL" != "$SENT" ] || [ "$MISSING" != 0 ]; then echo "TWO-NODE $MODE: FAIL (logs in $WORK)"; exit 1; fi
if [ "$MODE" = graceful ] && [ "$DUPS" != 0 ]; then echo "TWO-NODE graceful: FAIL, duplicates on a graceful handoff (logs in $WORK)"; exit 1; fi
echo "TWO-NODE $MODE: PASS"
