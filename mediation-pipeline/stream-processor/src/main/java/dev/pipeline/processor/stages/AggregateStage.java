package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;

/**
 * Configurable event-time windowed aggregation stage backed by a RocksDB {@link WindowStore}.
 *
 * <p>Groups records by {@code groupByField} over {@code windowSeconds} tumbling windows and computes
 * declarative metrics ({@code sum}, {@code count}, {@code min}, {@code max}) configured in {@code processor.yaml}.
 */
public class AggregateStage implements Stage {

    private final String stageName;
    private final Config config;
    private final String storeName;

    public AggregateStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config;
        if (config == null || config.getGroupByField() == null || config.getGroupByField().isBlank()) {
            throw new IllegalArgumentException("Aggregate stage '" + stageName + "' requires 'groupByField'");
        }
        if (config.getMetrics() == null || config.getMetrics().isEmpty()) {
            throw new IllegalArgumentException("Aggregate stage '" + stageName + "' requires non-empty 'metrics'");
        }
        this.storeName = (config.getStoreName() == null || config.getStoreName().isBlank())
                ? stageName + "-window-store"
                : config.getStoreName();
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        KStream<String, StageOutcome> validated = in.mapValues(record -> {
            JsonNode groupVal = record == null ? null : record.get(config.getGroupByField());
            if (groupVal == null || groupVal.asText().isBlank()) {
                return StageOutcome.failure(record, "missing groupByField '" + config.getGroupByField() + "'");
            }
            for (MetricSpec m : config.getMetrics()) {
                if (!"count".equalsIgnoreCase(m.getOp())) {
                    JsonNode src = record.get(m.getSource());
                    if (src == null || !src.isNumber()) {
                        return StageOutcome.failure(record,
                                "metric '" + m.getTarget() + "' source field '" + m.getSource() + "' is missing or non-numeric");
                    }
                }
            }
            return StageOutcome.success(record);
        });

        KStream<String, JsonNode> clean = StageOutcome.splitAndRoute(stageName, validated, ctx);
        if (config.isRekey()) {
            clean = clean.selectKey((key, value) -> value.get(config.getGroupByField()).asText());
        }

        Duration windowSize = Duration.ofSeconds(config.getWindowSeconds());
        Duration grace = Duration.ofSeconds(config.getGraceSeconds());

        KTable<Windowed<String>, JsonNode> totals = clean
                .groupByKey(Grouped.with(Serdes.String(), JsonSerde.instance()))
                .windowedBy(TimeWindows.ofSizeAndGrace(windowSize, grace))
                .aggregate(
                        this::initialAggregate,
                        this::accumulate,
                        Materialized.<String, JsonNode, WindowStore<Bytes, byte[]>>as(storeName)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerde.instance()));

        if ("final".equalsIgnoreCase(config.getEmitMode())) {
            totals = totals.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()));
        }

        return totals.toStream().map((windowedKey, agg) -> {
            ObjectNode out = ((ObjectNode) agg).deepCopy();
            out.put(config.getWindowStartField(), Instant.ofEpochMilli(windowedKey.window().start()).toString());
            out.put(config.getWindowEndField(), Instant.ofEpochMilli(windowedKey.window().end()).toString());
            return KeyValue.pair(windowedKey.key(), (JsonNode) out);
        });
    }

    private JsonNode initialAggregate() {
        ObjectNode node = JsonSerde.MAPPER.createObjectNode();
        node.put(config.getGroupByField(), "");
        for (MetricSpec m : config.getMetrics()) {
            String op = m.getOp().trim().toLowerCase();
            if ("count".equals(op)) {
                node.put(m.getTarget(), 0L);
            } else if ("sum".equals(op)) {
                if ("long".equalsIgnoreCase(m.getType())) {
                    node.put(m.getTarget(), 0L);
                } else {
                    node.put(m.getTarget(), 0.0);
                }
            }
        }
        return node;
    }

    private JsonNode accumulate(String key, JsonNode record, JsonNode currentAgg) {
        ObjectNode out = ((ObjectNode) currentAgg).deepCopy();
        out.put(config.getGroupByField(), record.path(config.getGroupByField()).asText(key));

        for (MetricSpec m : config.getMetrics()) {
            String op = m.getOp().trim().toLowerCase();
            String target = m.getTarget();
            boolean asLong = "long".equalsIgnoreCase(m.getType()) || "count".equals(op);

            switch (op) {
                case "count" -> out.put(target, currentAgg.path(target).asLong(0L) + 1L);
                case "sum" -> {
                    if (asLong) {
                        out.put(target, currentAgg.path(target).asLong(0L) + record.path(m.getSource()).asLong());
                    } else {
                        double updated = BigDecimal.valueOf(currentAgg.path(target).asDouble(0.0))
                                .add(record.get(m.getSource()).decimalValue())
                                .setScale(m.getScale(), RoundingMode.HALF_UP)
                                .doubleValue();
                        out.put(target, updated);
                    }
                }
                case "min" -> {
                    JsonNode existing = currentAgg.get(target);
                    BigDecimal incoming = record.get(m.getSource()).decimalValue();
                    BigDecimal chosen = (existing == null || existing.isNull())
                            ? incoming
                            : existing.decimalValue().min(incoming);
                    if (asLong) {
                        out.put(target, chosen.longValue());
                    } else {
                        out.put(target, chosen.setScale(m.getScale(), RoundingMode.HALF_UP).doubleValue());
                    }
                }
                case "max" -> {
                    JsonNode existing = currentAgg.get(target);
                    BigDecimal incoming = record.get(m.getSource()).decimalValue();
                    BigDecimal chosen = (existing == null || existing.isNull())
                            ? incoming
                            : existing.decimalValue().max(incoming);
                    if (asLong) {
                        out.put(target, chosen.longValue());
                    } else {
                        out.put(target, chosen.setScale(m.getScale(), RoundingMode.HALF_UP).doubleValue());
                    }
                }
                default -> throw new IllegalArgumentException("Unsupported aggregate metric op '" + op + "'");
            }
        }
        return out;
    }

    public static class Config {
        private String groupByField;
        private boolean rekey = false;
        private long windowSeconds = 60;
        private long graceSeconds = 10;
        private String emitMode = "update";
        private String windowStartField = "windowStart";
        private String windowEndField = "windowEnd";
        private String storeName;
        private List<MetricSpec> metrics = List.of();

        public String getGroupByField() { return groupByField; }
        public void setGroupByField(String groupByField) { this.groupByField = groupByField; }

        public boolean isRekey() { return rekey; }
        public void setRekey(boolean rekey) { this.rekey = rekey; }

        public long getWindowSeconds() { return windowSeconds; }
        public void setWindowSeconds(long windowSeconds) { this.windowSeconds = windowSeconds; }

        public long getGraceSeconds() { return graceSeconds; }
        public void setGraceSeconds(long graceSeconds) { this.graceSeconds = graceSeconds; }

        public String getEmitMode() { return emitMode; }
        public void setEmitMode(String emitMode) { this.emitMode = emitMode; }

        public String getWindowStartField() { return windowStartField; }
        public void setWindowStartField(String windowStartField) { this.windowStartField = windowStartField; }

        public String getWindowEndField() { return windowEndField; }
        public void setWindowEndField(String windowEndField) { this.windowEndField = windowEndField; }

        public String getStoreName() { return storeName; }
        public void setStoreName(String storeName) { this.storeName = storeName; }

        public List<MetricSpec> getMetrics() { return metrics; }
        public void setMetrics(List<MetricSpec> metrics) { this.metrics = metrics == null ? List.of() : metrics; }
    }

    public static class MetricSpec {
        private String op;
        private String source;
        private String target;
        private String type = "double";
        private int scale = 6;

        public String getOp() { return op; }
        public void setOp(String op) { this.op = op; }

        public String getSource() { return source; }
        public void setSource(String source) { this.source = source; }

        public String getTarget() { return target; }
        public void setTarget(String target) { this.target = target; }

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public int getScale() { return scale; }
        public void setScale(int scale) { this.scale = scale; }
    }
}
