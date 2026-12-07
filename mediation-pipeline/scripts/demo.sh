#!/usr/bin/env bash
# Runs the config-driven pipeline end to end. Usage: bash scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p logs data/inbox data/ref-inbox data/outbox

echo ">> Starting Kafka, Kafka UI, and creating topics"
docker compose up -d
docker compose wait kafka-init >/dev/null 2>&1 || sleep 15

echo ">> Building JARs"
mvn -q -DskipTests package

echo ">> Starting stream-processor (config/processor.yaml) and file-sink (config/sink.yaml)"
java -jar stream-processor/target/stream-processor.jar --config config/processor.yaml > logs/processor.log 2>&1 &
echo $! > logs/processor.pid
java -jar file-sink/target/file-sink.jar --config config/sink.yaml > logs/sink.log 2>&1 &
echo $! > logs/sink.pid
sleep 8

echo ">> Ingesting reference offers using config/source-offers.yaml + schemas/offer-ref.schema.yaml"
cp samples/offers.ndjson data/ref-inbox/
java -jar file-source/target/file-source.jar --config config/source-offers.yaml --once
sleep 3

echo ">> Ingesting usage CDRs using config/source-usage.yaml + schemas/usage-input.schema.yaml"
cp samples/usage-1.ndjson data/inbox/
java -jar file-source/target/file-source.jar --config config/source-usage.yaml --once

echo ">> Waiting for file-sink to flush (about 15s)"
sleep 15

echo; echo "=== data/outbox ==="; ls -1 data/outbox
echo; echo "=== summary ==="; cat data/outbox/*.ndjson || true
echo; echo "=== pipeline-errors ==="
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic pipeline-errors --from-beginning --timeout-ms 5000 2>/dev/null || true
echo; echo "=== parse-errors ==="
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 \
  --topic parse-errors --from-beginning --timeout-ms 5000 2>/dev/null || true

echo; echo "Stop with: bash scripts/stop.sh"
