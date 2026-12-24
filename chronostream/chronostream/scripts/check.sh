#!/usr/bin/env bash
# Everything a CI pipeline runs: debug build + tests, sanitizer build + tests, release build.
set -euo pipefail
cd "$(dirname "$0")/.."

# Kafka integration tests run when a local broker is up (scripts/kafka-dev.sh start).
if scripts/kafka-dev.sh status >/dev/null 2>&1; then
  export CHRONO_KAFKA_BROKERS=localhost:9092
  echo "kafka integration tests: enabled"
else
  echo "kafka integration tests: skipped (start Kafka with scripts/kafka-dev.sh start)"
fi

for preset in debug asan; do
  echo "== $preset =="
  cmake --preset "$preset" >/dev/null
  cmake --build --preset "$preset"
  ctest --preset "$preset"
done

echo "== release =="
cmake --preset release >/dev/null
cmake --build --preset release
echo "all checks passed"
