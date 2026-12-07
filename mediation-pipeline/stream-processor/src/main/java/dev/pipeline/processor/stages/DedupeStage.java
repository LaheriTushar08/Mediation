package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.processor.core.ErrorRecords;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

/**
 * Stage 3 - drops events whose "eventId" was already seen within the dedupe window.
 *
 * <p>Uses the Processor API with a persistent (RocksDB) key-value store: eventId -> first-seen time.
 * A wall-clock punctuator purges expired ids once a minute so the store does not grow forever.
 * Because the stream key (subscriberId) is stable, duplicates always land on the same partition/task.
 */
public class DedupeStage implements Stage {

    static final String STORE = "dedupe-store";
    private static final String FLAG = "_duplicate";

    @Override
    public String name() {
        return "dedupe";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        ctx.builder().addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(STORE), Serdes.String(), Serdes.Long()));

        long windowMs = ctx.config().dedupeWindowMs();
        ProcessorSupplier<String, JsonNode, String, JsonNode> supplier = () -> new DedupeProcessor(windowMs);
        KStream<String, JsonNode> flagged = in.process(supplier, STORE);

        Map<String, KStream<String, JsonNode>> branches = flagged
                .split(Named.as("dedupe-"))
                .branch((key, value) -> value.path(FLAG).asBoolean(false), Branched.as("dup"))
                .defaultBranch(Branched.as("new"));

        ctx.routeErrors(branches.get("dedupe-dup").mapValues(value -> ErrorRecords.of(
                name(), "duplicate eventId " + value.path("eventId").asText(), strip(value))));

        return branches.get("dedupe-new").mapValues(DedupeStage::strip);
    }

    private static JsonNode strip(JsonNode value) {
        ObjectNode copy = ((ObjectNode) value).deepCopy();
        copy.remove(FLAG);
        return copy;
    }

    static class DedupeProcessor implements Processor<String, JsonNode, String, JsonNode> {

        private final long windowMs;
        private ProcessorContext<String, JsonNode> context;
        private KeyValueStore<String, Long> seen;

        DedupeProcessor(long windowMs) {
            this.windowMs = windowMs;
        }

        @Override
        public void init(ProcessorContext<String, JsonNode> context) {
            this.context = context;
            this.seen = context.getStateStore(STORE);
            context.schedule(Duration.ofMinutes(1), PunctuationType.WALL_CLOCK_TIME, this::purge);
        }

        @Override
        public void process(Record<String, JsonNode> record) {
            String eventId = record.value().path("eventId").asText();
            boolean duplicate = seen.get(eventId) != null;
            if (!duplicate) {
                seen.put(eventId, System.currentTimeMillis());
            }
            ObjectNode flagged = ((ObjectNode) record.value()).deepCopy();
            flagged.put(FLAG, duplicate);
            context.forward(record.withValue(flagged));
        }

        private void purge(long now) {
            List<String> expired = new ArrayList<>();
            try (KeyValueIterator<String, Long> it = seen.all()) {
                while (it.hasNext()) {
                    var entry = it.next();
                    if (now - entry.value > windowMs) {
                        expired.add(entry.key);
                    }
                }
            }
            expired.forEach(seen::delete);
        }
    }
}
