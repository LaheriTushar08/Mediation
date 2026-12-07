package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Stage 2 - one session record with N entries in "usages" becomes N flat records (one per usage item).
 * Each flat record gets a deterministic "eventId" used for duplicate detection later.
 * The Kafka key (subscriberId) is unchanged, so no repartitioning is needed.
 */
public class SplitStage implements Stage {

    @Override
    public String name() {
        return "split";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        return in.flatMapValues(SplitStage::explode);
    }

    static List<JsonNode> explode(JsonNode session) {
        List<JsonNode> out = new ArrayList<>();
        JsonNode usages = session.path("usages");
        for (int i = 0; i < usages.size(); i++) {
            JsonNode usage = usages.get(i);
            ObjectNode flat = JsonSerde.MAPPER.createObjectNode();
            String sessionId = session.path("sessionId").asText();
            String serviceId = usage.path("serviceId").asText();
            flat.put("eventId", sessionId + ":" + serviceId + ":" + i);
            flat.put("sessionId", sessionId);
            flat.put("subscriberId", session.path("subscriberId").asText());
            flat.put("offerId", session.path("offerId").asText());
            flat.put("timestamp", session.path("timestamp").asText());
            flat.put("serviceId", serviceId);
            flat.put("bytes", usage.path("bytes").asLong());
            out.add(flat);
        }
        return out;
    }
}
