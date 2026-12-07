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

## Quick Start (GitHub Codespaces / Docker)

```bash
bash scripts/demo.sh
```

Open **Kafka UI** on port `8080` (Ports tab in Codespaces) to inspect topics and messages visually.
Stop everything with:

```bash
bash scripts/stop.sh
```

## Running Each Service Manually with Your Own Config

```bash
docker compose up -d
mvn -q -DskipTests package

# 1. Start stream-processor with your YAML config
java -jar stream-processor/target/stream-processor.jar --config config/processor.yaml

# 2. Start file-sink with your YAML config
java -jar file-sink/target/file-sink.jar --config config/sink.yaml

# 3. Load reference data once
java -jar file-source/target/file-source.jar --config config/source-offers.yaml --once

# 4. Run file-source continuously (watches inputDir from YAML)
java -jar file-source/target/file-source.jar --config config/source-usage.yaml
```

*(You can also set `CONFIG_FILE=path/to/file.yaml` instead of `--config`, and `KAFKA_BOOTSTRAP=host:port` to override `bootstrapServers` per environment.)*

## Unit Tests (No Docker Needed)

```bash
mvn test
```

Runs `RecordSchemaTest` and `PipelineTopologyTest` (including both `config/processor.yaml` and an arbitrary custom sensor schema/pipeline) in memory via `TopologyTestDriver`.
