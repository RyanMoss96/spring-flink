#!/usr/bin/env bash
# Downloads the Flink connector jars that docker-compose mounts into /opt/flink/lib.
set -euo pipefail
cd "$(dirname "$0")/../connectors"
BASE=https://repo1.maven.org/maven2/org/apache/flink
for jar in \
  "flink-sql-connector-kafka/5.0.0-2.2/flink-sql-connector-kafka-5.0.0-2.2.jar" \
  "flink-connector-http/1.0.0-2.2/flink-connector-http-1.0.0-2.2.jar"; do
  file=$(basename "$jar")
  if [[ -f "$file" ]]; then echo "already have $file"; continue; fi
  echo "downloading $file"
  curl -fsSL -o "$file" "$BASE/$jar"
done
