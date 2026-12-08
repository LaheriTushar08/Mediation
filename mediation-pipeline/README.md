# mediation-pipeline

A schema-driven, YAML-configurable streaming pipeline built on **Apache Kafka** and **Kafka Streams**.

None of the Java modules hardcode record fields, topic names, or business rules. Before deploying, you supply:
1. **Schemas (`schemas/*.yaml`)** — define record shapes and field types (`string`, `long`, `double`, `boolean`, `timestamp`, `object`, `array`).
2. **Service configs (`config/*.yaml`)** — configure `file-source`, `stream-processor` (which stages to run and their parameters), and `file-sink`.

```
  schemas/usage-input.schema.yaml                         schemas/usage-output.schema.yaml
               │                                                         │
               ▼                                                         ▼
 inbox/*.ndjson ──► [file-source] ──► raw-usage ──► [stream-processor] ──► usage-summary ──► [file-sink] ──► outbox/*.ndjson
               (config/source-usage.yaml)         (config/processor.yaml)                 (config/sink.yaml)
                       │                                     │
                       ▼ bad JSON / schema                   ▼ stage rejects
                  parse-errors                        pipeline-errors
```

## Project Layout

```
mediation-pipeline/
├── schemas/
│   ├── usage-input.schema.yaml    # Uniform input schema (file ingestion + stream processing)
│   ├── offer-ref.schema.yaml      # Reference table schema
│   └── usage-output.schema.yaml   # Final output schema (stream output projection + file-sink)
├── config/
│   ├── source-usage.yaml          # Deploys file-source for raw CDR files
│   ├── source-offers.yaml         # Deploys file-source for reference data
│   ├── processor.yaml             # Deploys stream-processor (ordered stage list + stage configs)
│   └── sink.yaml                  # Deploys file-sink
├── common/                        # YAML loader, RecordSchema validator/projector, JsonSerde
├── file-source/                   # Schema-driven NDJSON file producer
├── stream-processor/              # Configurable multi-stage Kafka Streams engine
└── file-sink/                     # Schema-aware atomic NDJSON file consumer
```

## Configurable Stages (`config/processor.yaml`)

You can add, remove, repeat, or reorder stages in `config/processor.yaml` without recompiling Java:

| Stage `type` | Configurable Parameters |
|---|---|
| `validate` | `enforceInputSchema` (`true`/`false`), `requireKey`, `rules` (`field` with `array[*].child` wildcards, `min`, `max`, `notEmpty`, `regex`, `allowedValues`) |
| `split` | `arrayField` (explodes 1 record with N items into N flat records), optional `indexField`, `targetField` |
| `dedupe` | `keyFields` (composite deduplication key), `windowSeconds`, `storeName` (RocksDB + wall-clock purge) |
| `enrich` | `refTopic` (`GlobalKTable`), `localKeyField`, `copyFields`, `missingPolicy` (`error` or `ignore`) |
| `map` | Ordered `operations`: `copy`, `rename`, `set`, `remove`, `concat`, `add`, `subtract`, `multiply`, `divide` |
| `aggregate` | `groupByField`, `rekey`, `windowSeconds`, `graceSeconds`, `emitMode` (`update`/`final`), `metrics` (`sum`, `count`, `min`, `max`) |

If `outputSchemaFile` is set in `processor.yaml`, the processor also validates and projects every outgoing record onto the output schema before writing to `outputTopic`.

## Quick Start (All Services in Docker)

```bash
bash scripts/demo.sh
```

This builds and starts **all 5 containers** (`kafka`, `kafka-ui`, `stream-processor`, `file-sink`, `file-source`), loads `samples/offers.ndjson`, drops `samples/usage-1.ndjson` into `data/inbox/`, and prints the output.

- **View Kafka UI:** port `8080` (Ports tab in Codespaces).
- **View container logs:** `docker compose logs -f stream-processor` (or `file-source`, `file-sink`).
- **Feed another file anytime:** `cp my-file.ndjson data/inbox/` (picked up automatically within 3s).
- **Change YAML config without rebuilding:** edit `config/*.yaml` or `schemas/*.yaml`, then run `docker compose restart stream-processor`.
- **Stop & clean temporary files (`data/`, `logs/`, `target/`):**
  ```bash
  bash scripts/stop.sh
  ```

## Unit Tests (No Docker Needed)

```bash
mvn test
```

Runs `RecordSchemaTest` and `PipelineTopologyTest` (including both `config/processor.yaml` and an arbitrary custom sensor schema/pipeline) in memory via `TopologyTestDriver`.
