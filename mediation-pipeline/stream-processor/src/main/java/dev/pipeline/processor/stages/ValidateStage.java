package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.processor.core.ErrorRecords;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;

/**
 * Stage 1 - rejects structurally invalid usage records.
 * Valid records continue; invalid ones go to the error topic with the reason.
 */
public class ValidateStage implements Stage {

    @Override
    public String name() {
        return "validate";
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        Map<String, KStream<String, JsonNode>> branches = in
                .split(Named.as("validate-"))
                .branch((key, value) -> problem(key, value) == null, Branched.as("ok"))
                .defaultBranch(Branched.as("bad"));

        ctx.routeErrors(branches.get("validate-bad")
                .mapValues((key, value) -> ErrorRecords.of(name(), problem(key, value), value)));

        return branches.get("validate-ok");
    }

    /** Returns the first problem found, or null if the record is valid. */
    static String problem(String key, JsonNode v) {
        if (key == null || key.isBlank()) {
            return "missing record key";
        }
        if (v == null || !v.isObject()) {
            return "record is not a JSON object";
        }
        for (String field : new String[] {"sessionId", "subscriberId", "offerId"}) {
            if (!v.path(field).isTextual() || v.path(field).asText().isBlank()) {
                return "missing or empty field '" + field + "'";
            }
        }
        if (!v.path("timestamp").isTextual()) {
            return "missing field 'timestamp'";
        }
        try {
            Instant.parse(v.path("timestamp").asText());
        } catch (DateTimeParseException e) {
            return "timestamp is not ISO-8601 (e.g. 2026-01-15T10:00:00Z)";
        }
        JsonNode usages = v.path("usages");
        if (!usages.isArray() || usages.isEmpty()) {
            return "'usages' must be a non-empty array";
        }
        for (int i = 0; i < usages.size(); i++) {
            JsonNode u = usages.get(i);
            if (!u.path("serviceId").isTextual() || u.path("serviceId").asText().isBlank()) {
                return "usages[" + i + "].serviceId is missing";
            }
            if (!u.path("bytes").isNumber() || u.path("bytes").asLong() < 0) {
                return "usages[" + i + "].bytes must be a number >= 0";
            }
        }
        return null;
    }
}
