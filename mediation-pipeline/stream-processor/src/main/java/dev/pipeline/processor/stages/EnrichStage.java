package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.ErrorRecords;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.util.Map;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Stage 4 - attaches plan name and rate from the reference topic (offerId -> {planName, ratePerMb}).
 *
 * <p>The reference topic is read as a GlobalKTable: every processor instance holds a full copy, so the
 * lookup works regardless of how the main stream is partitioned. Records whose offer is unknown are
 * rejected to the error topic.
 */
public class EnrichStage implements Stage {

    private static final String FLAG = "_enriched";

    @Override
    public String name() {
        return "enrich";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        GlobalKTable<String, JsonNode> offers = ctx.builder().globalTable(
                ctx.config().refOffersTopic(),
                Consumed.with(Serdes.String(), JsonSerde.instance()),
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as("ref-offers-store")
                        .withKeySerde(Serdes.String())
                        .withValueSerde(JsonSerde.instance()));

        KStream<String, JsonNode> joined = in.leftJoin(
                offers,
                (key, usage) -> usage.path("offerId").asText(),
                EnrichStage::merge);

        Map<String, KStream<String, JsonNode>> branches = joined
                .split(Named.as("enrich-"))
                .branch((key, value) -> value.path(FLAG).asBoolean(false), Branched.as("ok"))
                .defaultBranch(Branched.as("unknown"));

        ctx.routeErrors(branches.get("enrich-unknown").mapValues(value -> ErrorRecords.of(
                name(), "unknown offerId '" + value.path("offerId").asText() + "'", strip(value))));

        return branches.get("enrich-ok").mapValues(EnrichStage::strip);
    }

    private static JsonNode merge(JsonNode usage, JsonNode offer) {
        ObjectNode out = ((ObjectNode) usage).deepCopy();
        if (offer != null) {
            out.put("planName", offer.path("planName").asText());
            out.put("ratePerMb", offer.path("ratePerMb").asDouble());
        }
        out.put(FLAG, offer != null);
        return out;
    }

    private static JsonNode strip(JsonNode value) {
        ObjectNode copy = ((ObjectNode) value).deepCopy();
        copy.remove(FLAG);
        return copy;
    }
}
