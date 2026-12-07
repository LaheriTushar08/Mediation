# mediation-pipeline

A small, self-contained streaming pipeline built on Apache Kafka and Kafka Streams. It reads usage records
from files, validates / flattens / de-duplicates / enriches / prices / aggregates them, and writes the result
back out to files.

```
 inbox/*.ndjson          raw-usage                                                usage-summary        outbox/*.ndjson
 ┌───────────┐  ───►  ┌───────────┐  ───►  ┌──────────────────────┐  ───►  ┌───────────────┐  ───►  ┌───────────┐
 │file-source│        │   topic   │        │   stream-processor   │        │     topic     │        │ file-sink │
 └─────┬─────┘        └───────────┘        │ validate → split →   │        └───────────────┘        └───────────┘
       │ bad lines                         │ dedupe → enrich →    │
       ▼                                   │ map → aggregate      │  ref-offers (GlobalKTable)
  parse-errors                             └──────────┬───────────┘
                                                      │ rejected records
                                                      ▼
                                               pipeline-errors
```

## Modules

| Module | What it does |
|---|---|
| `common` | JSON serde, topic names, env helper |
| `file-source` | Reads NDJSON files, publishes each line (keyed by `subscriberId`), archives the file. Bad lines → `parse-errors`. Also used to load reference data. |
| `stream-processor` | Kafka Streams app; the processing stages below |
| `file-sink` | Consumes `usage-summary`, writes batch files to `data/outbox` (at-least-once, atomic rename) |

## Stages (`stream-processor`)

Stages are plain Java classes implementing `Stage`. The order is configurable with `PIPELINE_STAGES`
(default `validate,split,dedupe,enrich,map,aggregate`). Every stage sends records it rejects to the
`pipeline-errors` topic, wrapped with the stage name and the reason.

| Stage | Technique |
|---|---|
| `validate` | `KStream.split()` into valid / invalid branches |
| `split` | `flatMapValues` - one session with N usage items becomes N records |
| `dedupe` | Processor API + persistent key-value store (RocksDB) + wall-clock punctuator to expire ids |
| `enrich` | `GlobalKTable` lookup on the compacted `ref-offers` topic; unknown offers rejected |
| `map` | Normalises the record and computes `charge = MiB * ratePerMb` |
| `aggregate` | Tumbling event-time windows per subscriber: total bytes, total charge, record count |

## Run it (GitHub Codespaces or any machine with Docker, Java 17 and Maven)

```bash
bash scripts/demo.sh
```

That starts Kafka (KRaft, single broker), creates topics, builds, starts the processor and sink, loads the
reference offers, feeds `samples/usage-1.ndjson`, and prints the results. Stop with `bash scripts/stop.sh`.

Expected result from the sample file:

- `sub-100`: 3 records, 8388608 bytes, charge 4.0
- `sub-200`: 2 records, charge 2.1
- `pipeline-errors`: 4 records (2 duplicates, 1 negative bytes, 1 unknown offer)
- `parse-errors`: 2 records (missing `subscriberId`, not JSON)

### Run the pieces by hand

```bash
docker compose up -d
mvn -q -DskipTests package

java -jar stream-processor/target/stream-processor.jar          # terminal 1
java -jar file-sink/target/file-sink.jar                        # terminal 2

# load reference data once
SOURCE_DIR=data/ref-inbox TARGET_TOPIC=ref-offers KEY_FIELD=offerId ONCE=true \
  java -jar file-source/target/file-source.jar

java -jar file-source/target/file-source.jar                    # terminal 3, then drop files in data/inbox
```

### Tests (no Kafka or Docker needed)

```bash
mvn test
```

`PipelineTopologyTest` runs the full stage chain in memory with `TopologyTestDriver`.

## Configuration (environment variables)

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | all |
| `PIPELINE_STAGES` | `validate,split,dedupe,enrich,map,aggregate` | processor |
| `DEDUPE_WINDOW_MS` | `600000` | processor |
| `AGGREGATE_WINDOW_SEC` / `AGGREGATE_GRACE_SEC` | `60` / `10` | processor |
| `AGGREGATE_EMIT` | `update` (or `final`: one result per closed window; needs later records to advance stream time) | processor |
| `SOURCE_DIR`, `ARCHIVE_DIR`, `TARGET_TOPIC`, `KEY_FIELD`, `POLL_SECONDS`, `ONCE` | `data/inbox`, `data/archive`, `raw-usage`, `subscriberId`, `3`, `false` | file-source |
| `SINK_TOPIC`, `OUT_DIR`, `FLUSH_SECONDS`, `GROUP_ID` | `usage-summary`, `data/outbox`, `10`, `file-sink` | file-sink |

## Input format

One JSON object per line:

```json
{"sessionId":"s1","subscriberId":"sub-100","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
 "usages":[{"serviceId":"data","bytes":2097152},{"serviceId":"video","bytes":1048576}]}
```

Reference data (`ref-offers`): `{"offerId":"o1","planName":"Basic","ratePerMb":0.50}`

## Design notes

- All records are keyed by `subscriberId`, so duplicates and aggregates for one subscriber always meet on the
  same partition and no stage needs a repartition topic.
- Event time comes from the record's own `timestamp` field (`UsageTimestampExtractor`).
- Records are handled as JSON trees, which keeps stages small; the trade-off is no compile-time schema.
  Moving to Avro + Schema Registry would be the natural next step.

## Ideas to extend

- A `route` stage (send records to different topics by predicate)
- A stream-stream `correlate` stage (windowed join)
- Metrics endpoint and a health check
- Real Kafka Connect connectors in place of `file-source` / `file-sink`
