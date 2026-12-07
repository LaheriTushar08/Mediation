package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

/**
 * Configurable stateful deduplication stage backed by RocksDB.
 *
 * <p>Builds a composite key from {@code keyFields} in {@code processor.yaml} and suppresses any duplicate
 * arriving within {@code windowSeconds}, routing duplicates to the pipeline error topic.
 */
public class DedupeStage implements Stage {

    private final String stageName;
    private final Config config;
    private final String storeName;

    public DedupeStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config;
        if (config == null || config.getKeyFields() == null || config.getKeyFields().isEmpty()) {
            throw new IllegalArgumentException("Dedupe stage '" + stageName + "' requires non-empty 'keyFields'");
        }
        this.storeName = (config.getStoreName() == null || config.getStoreName().isBlank())
                ? stageName + "-store"
                : config.getStoreName();
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        ctx.builder().addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(storeName), Serdes.String(), Serdes.Long()));

        long windowMs = config.getWindowSeconds() * 1000L;
        List<String> keyFields = List.copyOf(config.getKeyFields());
        ProcessorSupplier<String, JsonNode, String, StageOutcome> supplier =
                () -> new DedupeProcessor(storeName, keyFields, windowMs);

        KStream<String, StageOutcome> outcomes = in.process(supplier, storeName);
        return StageOutcome.splitAndRoute(stageName, outcomes, ctx);
    }

    static class DedupeProcessor implements Processor<String, JsonNode, String, StageOutcome> {

        private final String storeName;
        private final List<String> keyFields;
        private final long windowMs;
        private ProcessorContext<String, StageOutcome> context;
        private KeyValueStore<String, Long> seen;

        DedupeProcessor(String storeName, List<String> keyFields, long windowMs) {
            this.storeName = storeName;
            this.keyFields = keyFields;
            this.windowMs = windowMs;
        }

        @Override
        public void init(ProcessorContext<String, StageOutcome> context) {
            this.context = context;
            this.seen = context.getStateStore(storeName);
            context.schedule(Duration.ofMinutes(1), PunctuationType.WALL_CLOCK_TIME, this::purgeExpired);
        }

        @Override
        public void process(Record<String, JsonNode> record) {
            JsonNode value = record.value();
            StringJoiner joiner = new StringJoiner("|");
            for (String field : keyFields) {
                JsonNode f = value == null ? null : value.get(field);
                if (f == null || f.isNull() || f.asText().isBlank()) {
                    context.forward(record.withValue(
                            StageOutcome.failure(value, "missing dedupe keyField '" + field + "'")));
                    return;
                }
                joiner.add(f.asText());
            }

            String compositeKey = joiner.toString();
            Long firstSeen = seen.get(compositeKey);
            long now = System.currentTimeMillis();
            if (firstSeen != null && (now - firstSeen) <= windowMs) {
                context.forward(record.withValue(
                        StageOutcome.failure(value, "duplicate key '" + compositeKey + "'")));
            } else {
                seen.put(compositeKey, now);
                context.forward(record.withValue(StageOutcome.success(value)));
            }
        }

        private void purgeExpired(long now) {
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

    public static class Config {
        private List<String> keyFields = List.of();
        private long windowSeconds = 600;
        private String storeName;

        public List<String> getKeyFields() { return keyFields; }
        public void setKeyFields(List<String> keyFields) { this.keyFields = keyFields == null ? List.of() : keyFields; }

        public long getWindowSeconds() { return windowSeconds; }
        public void setWindowSeconds(long windowSeconds) { this.windowSeconds = windowSeconds; }

        public String getStoreName() { return storeName; }
        public void setStoreName(String storeName) { this.storeName = storeName; }
    }
}
