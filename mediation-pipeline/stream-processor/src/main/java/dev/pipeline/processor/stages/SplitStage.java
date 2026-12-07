package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Configurable 1-to-N array flattening stage.
 *
 * <p>Explodes {@code arrayField} on each input record into one record per array element, preserving all other
 * parent fields and optionally recording the element position in {@code indexField}.
 */
public class SplitStage implements Stage {

    private final String stageName;
    private final Config config;

    public SplitStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config;
        if (config == null || config.getArrayField() == null || config.getArrayField().isBlank()) {
            throw new IllegalArgumentException("Split stage '" + stageName + "' requires 'arrayField'");
        }
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        KStream<String, StageOutcome> checked = in.mapValues(record -> {
            if (record == null || !record.isObject()) {
                return StageOutcome.failure(record, "record is not a JSON object");
            }
            JsonNode arr = record.get(config.getArrayField());
            if (arr == null || !arr.isArray()) {
                return StageOutcome.failure(record, "field '" + config.getArrayField() + "' is missing or not an array");
            }
            if (arr.isEmpty() && !config.isDropOnEmpty()) {
                return StageOutcome.failure(record, "array field '" + config.getArrayField() + "' is empty");
            }
            return StageOutcome.success(record);
        });

        KStream<String, JsonNode> valid = StageOutcome.splitAndRoute(stageName, checked, ctx);
        return valid.flatMapValues(this::explode);
    }

    private List<JsonNode> explode(JsonNode parent) {
        List<JsonNode> out = new ArrayList<>();
        JsonNode array = parent.get(config.getArrayField());
        for (int i = 0; i < array.size(); i++) {
            ObjectNode flat = JsonSerde.MAPPER.createObjectNode();

            Iterator<Map.Entry<String, JsonNode>> fields = parent.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                if (!entry.getKey().equals(config.getArrayField())) {
                    flat.set(entry.getKey(), entry.getValue().deepCopy());
                }
            }

            JsonNode element = array.get(i);
            if (config.getTargetField() != null && !config.getTargetField().isBlank()) {
                flat.set(config.getTargetField(), element.deepCopy());
            } else if (element.isObject()) {
                flat.setAll((ObjectNode) element.deepCopy());
            } else {
                flat.set(config.getArrayField() + "Item", element.deepCopy());
            }

            if (config.getIndexField() != null && !config.getIndexField().isBlank()) {
                flat.put(config.getIndexField(), i);
            }
            out.add(flat);
        }
        return out;
    }

    public static class Config {
        private String arrayField;
        private String targetField;
        private String indexField;
        private boolean dropOnEmpty = false;

        public String getArrayField() { return arrayField; }
        public void setArrayField(String arrayField) { this.arrayField = arrayField; }

        public String getTargetField() { return targetField; }
        public void setTargetField(String targetField) { this.targetField = targetField; }

        public String getIndexField() { return indexField; }
        public void setIndexField(String indexField) { this.indexField = indexField; }

        public boolean isDropOnEmpty() { return dropOnEmpty; }
        public void setDropOnEmpty(boolean dropOnEmpty) { this.dropOnEmpty = dropOnEmpty; }
    }
}
