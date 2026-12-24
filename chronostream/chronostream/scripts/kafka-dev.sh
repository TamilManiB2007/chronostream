#!/usr/bin/env bash
# Local single-node Kafka in KRaft mode (no ZooKeeper) for development and tests.
#   scripts/kafka-dev.sh start | stop | status | reset
# KAFKA_HOME defaults to /opt/kafka. Data lives in .kafka-data/ (git-ignored).
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/.kafka-data"
CONF="$DATA/server.properties"
LOG="$DATA/kafka.log"
PORT="${KAFKA_PORT:-9092}"

write_config() {
  mkdir -p "$DATA/logs"
  cat > "$CONF" <<CFG
process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=localhost:9093
listeners=PLAINTEXT://localhost:${PORT},CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:${PORT}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$DATA/logs
num.partitions=6
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
CFG
}

is_up() { "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "localhost:$PORT" --list >/dev/null 2>&1; }

case "${1:-}" in
  start)
    if is_up; then echo "kafka already running on localhost:$PORT"; exit 0; fi
    if [[ ! -f "$DATA/logs/meta.properties" ]]; then
      write_config
      id="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
      "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$id" -c "$CONF" >/dev/null
    fi
    KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms512m -Xmx1g}" nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF" >"$LOG" 2>&1 &
    for _ in $(seq 1 60); do
      if is_up; then echo "kafka started on localhost:$PORT (log: $LOG)"; exit 0; fi
      sleep 1
    done
    echo "kafka did not start within 60s; see $LOG" >&2; exit 1
    ;;
  stop)
    pkill -f "kafka.Kafka $CONF" && echo "kafka stopped" || echo "kafka not running"
    ;;
  status)
    if is_up; then echo "running on localhost:$PORT"; else echo "not running"; exit 1; fi
    ;;
  reset)
    "$0" stop || true; sleep 2; rm -rf "$DATA"; echo "kafka data removed"
    ;;
  *)
    echo "usage: $0 start|stop|status|reset" >&2; exit 2
    ;;
esac
