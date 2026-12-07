package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import java.time.Instant;

/** Builds the envelope written to the dead-letter topic. */
public final class ErrorRecords {

    private ErrorRecords() {
    }

    public static JsonNode of(String stage, String reason, JsonNode original) {
        ObjectNode node = JsonSerde.MAPPER.createObjectNode();
        node.put("stage", stage);
        node.put("reason", reason);
        node.put("failedAt", Instant.now().toString());
        node.set("record", original == null ? NullNode.getInstance() : original);
        return node;
    }
}
