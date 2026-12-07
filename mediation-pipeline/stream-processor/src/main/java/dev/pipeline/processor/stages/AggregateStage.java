package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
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
 * Stage 6 - per-subscriber totals (bytes, charge, record count) in tumbling event-time windows.
 *
 * <p>Emit mode "update" (default) publishes the running total after every record, which is easy to watch in a
 * demo. Mode "final" publishes one result per window once the window has closed; that needs stream time to
 * advance past the window end + grace, i.e. later records must keep arriving.
 */
public class AggregateStage implements Stage {

    @Override
    public String name() {
        return "aggregate";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        Duration size = Duration.ofSeconds(ctx.config().aggregateWindowSec());
        Duration grace = Duration.ofSeconds(ctx.config().aggregateGraceSec());

        KTable<Windowed<String>, JsonNode> totals = in
                .groupByKey(Grouped.with(Serdes.String(), JsonSerde.instance()))
                .windowedBy(TimeWindows.ofSizeAndGrace(size, grace))
                .aggregate(
                        AggregateStage::initial,
                        (key, value, aggregate) -> add(key, value, aggregate),
                        Materialized.<String, JsonNode, WindowStore<Bytes, byte[]>>as("usage-window-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerde.instance()));

        if ("final".equalsIgnoreCase(ctx.config().aggregateEmit())) {
            totals = totals.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()));
        }

        return totals.toStream().map((windowedKey, total) -> {
            ObjectNode out = ((ObjectNode) total).deepCopy();
            out.put("windowStart", Instant.ofEpochMilli(windowedKey.window().start()).toString());
            out.put("windowEnd", Instant.ofEpochMilli(windowedKey.window().end()).toString());
            return KeyValue.pair(windowedKey.key(), (JsonNode) out);
        });
    }

    private static JsonNode initial() {
        ObjectNode node = JsonSerde.MAPPER.createObjectNode();
        node.put("subscriberId", "");
        node.put("totalBytes", 0L);
        node.put("totalCharge", 0.0);
        node.put("recordCount", 0L);
        return node;
    }

    private static JsonNode add(String key, JsonNode value, JsonNode aggregate) {
        ObjectNode out = ((ObjectNode) aggregate).deepCopy();
        out.put("subscriberId", key);
        out.put("totalBytes", aggregate.path("totalBytes").asLong() + value.path("bytes").asLong());
        double charge = BigDecimal.valueOf(aggregate.path("totalCharge").asDouble())
                .add(BigDecimal.valueOf(value.path("charge").asDouble()))
                .setScale(6, RoundingMode.HALF_UP)
                .doubleValue();
        out.put("totalCharge", charge);
        out.put("recordCount", aggregate.path("recordCount").asLong() + 1);
        return out;
    }
}
