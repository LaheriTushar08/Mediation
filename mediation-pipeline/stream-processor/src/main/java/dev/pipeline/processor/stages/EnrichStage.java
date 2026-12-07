package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.util.List;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Configurable broadcast enrichment stage backed by a Kafka {@link GlobalKTable}.
 *
 * <p>Looks up {@code localKeyField} in {@code refTopic} and copies {@code copyFields} onto the streaming record.
 * Missing reference keys either route to the error topic ({@code missingPolicy: error}) or pass through unchanged
 * ({@code missingPolicy: ignore}).
 */
public class EnrichStage implements Stage {

    private final String stageName;
    private final Config config;
    private final String storeName;

    public EnrichStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config;
        if (config == null || config.getRefTopic() == null || config.getRefTopic().isBlank()) {
            throw new IllegalArgumentException("Enrich stage '" + stageName + "' requires 'refTopic'");
        }
        if (config.getLocalKeyField() == null || config.getLocalKeyField().isBlank()) {
            throw new IllegalArgumentException("Enrich stage '" + stageName + "' requires 'localKeyField'");
        }
        if (config.getCopyFields() == null || config.getCopyFields().isEmpty()) {
            throw new IllegalArgumentException("Enrich stage '" + stageName + "' requires non-empty 'copyFields'");
        }
        this.storeName = (config.getStoreName() == null || config.getStoreName().isBlank())
                ? "ref-store-" + config.getRefTopic()
                : config.getStoreName();
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        GlobalKTable<String, JsonNode> refTable = ctx.globalTable(config.getRefTopic(), storeName);
        boolean ignoreMissing = "ignore".equalsIgnoreCase(config.getMissingPolicy());

        KStream<String, StageOutcome> outcomes = in.leftJoin(
                refTable,
                (key, record) -> record.path(config.getLocalKeyField()).asText(""),
                (record, refRecord) -> merge(record, refRecord, ignoreMissing));

        return StageOutcome.splitAndRoute(stageName, outcomes, ctx);
    }

    private StageOutcome merge(JsonNode record, JsonNode refRecord, boolean ignoreMissing) {
        if (refRecord == null) {
            if (ignoreMissing) {
                return StageOutcome.success(record);
            }
            String fk = record.path(config.getLocalKeyField()).asText("");
            return StageOutcome.failure(record,
                    "reference key '" + fk + "' (field '" + config.getLocalKeyField()
                            + "') not found in topic '" + config.getRefTopic() + "'");
        }

        ObjectNode enriched = ((ObjectNode) record).deepCopy();
        for (String field : config.getCopyFields()) {
            JsonNode val = refRecord.get(field);
            if (val != null) {
                enriched.set(field, val.deepCopy());
            }
        }
        return StageOutcome.success(enriched);
    }

    public static class Config {
        private String refTopic;
        private String localKeyField;
        private List<String> copyFields = List.of();
        private String missingPolicy = "error";
        private String storeName;

        public String getRefTopic() { return refTopic; }
        public void setRefTopic(String refTopic) { this.refTopic = refTopic; }

        public String getLocalKeyField() { return localKeyField; }
        public void setLocalKeyField(String localKeyField) { this.localKeyField = localKeyField; }

        public List<String> getCopyFields() { return copyFields; }
        public void setCopyFields(List<String> copyFields) { this.copyFields = copyFields == null ? List.of() : copyFields; }

        public String getMissingPolicy() { return missingPolicy; }
        public void setMissingPolicy(String missingPolicy) { this.missingPolicy = missingPolicy; }

        public String getStoreName() { return storeName; }
        public void setStoreName(String storeName) { this.storeName = storeName; }
    }
}
