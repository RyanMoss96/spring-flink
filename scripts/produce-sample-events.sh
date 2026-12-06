#!/usr/bin/env bash
# Publishes sample-events.jsonl (or a file you pass) to the global-payment-events topic.
set -euo pipefail
FILE="${1:-$(dirname "$0")/../sample-events.jsonl}"
docker exec -i broker /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server broker:29092 --topic global-payment-events < "$FILE"
echo "sent $(wc -l < "$FILE" | tr -d ' ') events"
