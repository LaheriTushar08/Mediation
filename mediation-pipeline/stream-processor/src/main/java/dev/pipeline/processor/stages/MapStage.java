package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Stage 5 - builds the normalised output record and computes the charge:
 * {@code charge = bytes / 1 MiB * ratePerMb}.
 */
public class MapStage implements Stage {

    private static final double BYTES_PER_MB = 1_048_576.0;

    @Override
    public String name() {
        return "map";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        return in.mapValues(MapStage::toCharged);
    }

    static JsonNode toCharged(JsonNode in) {
        long bytes = in.path("bytes").asLong();
        double ratePerMb = in.path("ratePerMb").asDouble(0.0);
        double megabytes = bytes / BYTES_PER_MB;
        double charge = BigDecimal.valueOf(megabytes * ratePerMb).setScale(6, RoundingMode.HALF_UP).doubleValue();

        ObjectNode out = JsonSerde.MAPPER.createObjectNode();
        out.put("eventId", in.path("eventId").asText());
        out.put("subscriberId", in.path("subscriberId").asText());
        out.put("sessionId", in.path("sessionId").asText());
        out.put("serviceId", in.path("serviceId").asText());
        out.put("offerId", in.path("offerId").asText());
        out.put("planName", in.path("planName").asText("unknown"));
        out.put("eventTime", in.path("timestamp").asText());
        out.put("bytes", bytes);
        out.put("megabytes", BigDecimal.valueOf(megabytes).setScale(6, RoundingMode.HALF_UP).doubleValue());
        out.put("ratePerMb", ratePerMb);
        out.put("charge", charge);
        return out;
    }
}
