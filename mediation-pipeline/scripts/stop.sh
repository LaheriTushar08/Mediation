#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for f in logs/processor.pid logs/sink.pid; do
  [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null && rm -f "$f"
done
docker compose down
