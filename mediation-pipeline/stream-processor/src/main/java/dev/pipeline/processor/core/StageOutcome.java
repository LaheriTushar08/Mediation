package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;

/**
 * In-memory result of evaluating a stage on one record: either {@code ok(record)} or {@code failed(original, reason)}.
 * Never written to Kafka directly; {@link #splitAndRoute} immediately separates good records from errors.
 */
public record StageOutcome(JsonNode value, String errorReason) {

    public boolean ok() {
        return errorReason == null;
    }

    public static StageOutcome success(JsonNode value) {
        return new StageOutcome(value, null);
    }

    public static StageOutcome failure(JsonNode original, String errorReason) {
        return new StageOutcome(original, errorReason);
    }

    public static KStream<String, JsonNode> splitAndRoute(
            String stageName, KStream<String, StageOutcome> outcomes, PipelineContext ctx) {
        String prefix = stageName.replaceAll("[^a-zA-Z0-9_-]", "_") + "-";
        Map<String, KStream<String, StageOutcome>> branches = outcomes
                .split(Named.as(prefix))
                .branch((k, outcome) -> outcome.ok(), Branched.as("ok"))
                .defaultBranch(Branched.as("err"));

        ctx.routeErrors(branches.get(prefix + "err")
                .mapValues(outcome -> ErrorRecords.of(stageName, outcome.errorReason(), outcome.value())));

        return branches.get(prefix + "ok").mapValues(StageOutcome::value);
    }
}
