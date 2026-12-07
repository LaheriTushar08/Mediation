#!/usr/bin/env bash
# Runs the whole demo end to end. Usage: bash scripts/demo.sh
# Starts Kafka, builds the jars, runs processor + sink in the background, then feeds the sample files.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p logs data/inbox data/ref-inbox data/outbox

echo ">> Starting Kafka and creating topics"
docker compose up -d
docker compose wait kafka-init >/dev/null 2>&1 || sleep 15

echo ">> Building"
mvn -q -DskipTests package

echo ">> Starting stream processor and file sink (logs in ./logs)"
java -jar stream-processor/target/stream-processor.jar > logs/processor.log 2>&1 &
echo $! > logs/processor.pid
java -jar file-sink/target/file-sink.jar > logs/sink.log 2>&1 &
echo $! > logs/sink.pid
sleep 8

echo ">> Loading reference data (offers)"
cp samples/offers.ndjson data/ref-inbox/
SOURCE_DIR=data/ref-inbox TARGET_TOPIC=ref-offers KEY_FIELD=offerId ONCE=true \
  java -jar file-source/target/file-source.jar
sleep 3

echo ">> Feeding usage sample file"
cp samples/usage-1.ndjson data/inbox/
ONCE=true java -jar file-source/target/file-source.jar

echo ">> Waiting for the sink to flush (about 15s)"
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
