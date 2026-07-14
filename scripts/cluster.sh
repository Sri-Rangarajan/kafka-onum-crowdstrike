#!/usr/bin/env bash
# Bash equivalents of the PowerShell helpers, for Linux/macOS/WSL/Git Bash.
#
#   ./scripts/cluster.sh create-topic
#   ./scripts/cluster.sh produce [count]
#   ./scripts/cluster.sh consume
#
set -euo pipefail

TOPIC="${TOPIC_NAME:-crowdstrike-events}"
PARTS="${TOPIC_PARTITIONS:-3}"
REPL="${TOPIC_REPLICATION:-3}"

case "${1:-}" in
  create-topic)
    docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 \
      --create --if-not-exists --topic "$TOPIC" \
      --partitions "$PARTS" --replication-factor "$REPL"
    docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
    ;;
  produce)
    n="${2:-10}"
    for i in $(seq 1 "$n"); do
      ts=$(( $(date +%s) * 1000 ))
      printf '{"event":{"timestamp":%s,"severity":"High","event_type":"DetectionSummary","host":"WKS-%s","seq":%s}}\n' \
        "$ts" "$RANDOM" "$i"
    done | docker exec -i kafka1 kafka-console-producer --bootstrap-server localhost:9092 --topic "$TOPIC"
    echo "Sent $n event(s) to $TOPIC"
    ;;
  consume)
    docker exec -it kafka1 kafka-console-consumer --bootstrap-server localhost:9092 \
      --topic "$TOPIC" --from-beginning
    ;;
  *)
    echo "Usage: $0 {create-topic|produce [count]|consume}" >&2
    exit 1
    ;;
esac
