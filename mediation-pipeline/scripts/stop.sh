#!/usr/bin/env bash
# Stops all Docker containers and deletes temporary/generated runtime files.
# Keeps config/, schemas/, samples/, and source code untouched.
set -euo pipefail
cd "$(dirname "$0")/.."

echo ">> Stopping and removing containers"
docker compose down --remove-orphans

echo ">> Cleaning temporary runtime directories"
rm -rf data/inbox data/ref-inbox data/archive data/outbox logs
rm -rf common/target stream-processor/target file-source/target file-sink/target

echo ">> Clean stop complete."
