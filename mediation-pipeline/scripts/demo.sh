#!/usr/bin/env bash
# Starts the entire stack in Docker, loads reference data, feeds sample usage, and prints results.
# Usage: bash scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p data/inbox data/ref-inbox data/archive data/outbox

echo ">> Building and starting all services in Docker"
docker compose up -d --build

echo ">> Waiting for stream-processor and file-sink to join Kafka..."
sleep 10

echo ">> Loading reference offers (config/source-offers.yaml)"
cp samples/offers.ndjson data/ref-inbox/
docker compose run --rm --no-deps file-source --config /app/config/source-offers.yaml --once
sleep 3

echo ">> Dropping sample usage file into data/inbox (file-source container picks it up automatically)"
cp samples/usage-1.ndjson data/inbox/

echo ">> Waiting for processing and file-sink flush (about 15s)..."
sleep 15

echo; echo "=== Running Containers ==="
docker compose ps
echo; echo "=== data/outbox ==="
ls -1 data/outbox || true
echo; echo "=== summary ==="
cat data/outbox/*.ndjson || true
echo; echo "=== pipeline-errors ==="
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic pipeline-errors --from-beginning --timeout-ms 5000 2>/dev/null || true
echo; echo "=== parse-errors ==="
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic parse-errors --from-beginning --timeout-ms 5000 2>/dev/null || true

echo; echo "Kafka UI: port 8080 (Ports tab in Codespaces)"
echo "Stop & clean temporary files with: bash scripts/stop.sh"
