package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.schema.RecordSchema;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Configurable validation stage.
 *
 * <p>Validates records against {@code inputSchema} (when present) and evaluates declarative rules
 * declared in {@code processor.yaml} (numeric min/max, regex, allowedValues, notEmpty, including
 * nested paths and {@code array[*].field} wildcards).
 */
public class ValidateStage implements Stage {

    private final String stageName;
    private final Config config;
    private final Map<String, Pattern> compiledPatterns = new HashMap<>();

    public ValidateStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config == null ? new Config() : config;
        for (Rule rule : this.config.getRules()) {
            if (rule.getField() == null || rule.getField().isBlank()) {
                throw new IllegalArgumentException("Validate rule in stage '" + stageName + "' requires 'field'");
            }
            if (rule.getRegex() != null && !rule.getRegex().isBlank()) {
                compiledPatterns.put(rule.getRegex(), Pattern.compile(rule.getRegex()));
            }
        }
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        RecordSchema schema = config.isEnforceInputSchema() ? ctx.inputSchema() : null;
        KStream<String, StageOutcome> outcomes = in.mapValues((key, value) -> evaluate(key, value, schema));
        return StageOutcome.splitAndRoute(stageName, outcomes, ctx);
    }

    private StageOutcome evaluate(String key, JsonNode value, RecordSchema schema) {
        if (config.isRequireKey() && (key == null || key.isBlank())) {
            return StageOutcome.failure(value, "missing Kafka record key");
        }
        if (value == null || !value.isObject()) {
            return StageOutcome.failure(value, "record is not a JSON object");
        }

        JsonNode working = value;
        if (schema != null) {
            RecordSchema.ValidationResult res = schema.validateAndNormalize(value);
            if (!res.valid()) {
                return StageOutcome.failure(value, "schema '" + schema.getName() + "': " + res.error());
            }
            working = res.record();
        }

        for (Rule rule : config.getRules()) {
            String[] segments = rule.getField().split("\\.");
            List<PathValue> targets = new ArrayList<>();
            collectTargets(working, segments, 0, "", targets);
            for (PathValue pv : targets) {
                String err = checkRule(rule, pv.path(), pv.node());
                if (err != null) {
                    return StageOutcome.failure(value, err);
                }
            }
        }
        return StageOutcome.success(working);
    }

    private String checkRule(Rule rule, String path, JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            if (Boolean.TRUE.equals(rule.getNotEmpty())) {
                return "field '" + path + "' is missing or null";
            }
            return null;
        }
        if (Boolean.TRUE.equals(rule.getNotEmpty())) {
            if ((node.isTextual() && node.asText().isBlank()) || (node.isArray() && node.isEmpty())) {
                return "field '" + path + "' must not be empty";
            }
        }
        if (rule.getMin() != null) {
            if (!node.isNumber() || node.asDouble() < rule.getMin()) {
                return "field '" + path + "' must be >= " + rule.getMin();
            }
        }
        if (rule.getMax() != null) {
            if (!node.isNumber() || node.asDouble() > rule.getMax()) {
                return "field '" + path + "' must be <= " + rule.getMax();
            }
        }
        if (rule.getRegex() != null && !rule.getRegex().isBlank()) {
            Pattern p = compiledPatterns.get(rule.getRegex());
            if (!node.isTextual() || !p.matcher(node.asText()).matches()) {
                return "field '" + path + "' does not match pattern '" + rule.getRegex() + "'";
            }
        }
        if (rule.getAllowedValues() != null && !rule.getAllowedValues().isEmpty()) {
            if (!node.isValueNode() || !rule.getAllowedValues().contains(node.asText())) {
                return "field '" + path + "' must be one of " + rule.getAllowedValues();
            }
        }
        return null;
    }

    private static void collectTargets(JsonNode current, String[] segments, int idx,
                                       String prefix, List<PathValue> out) {
        if (idx >= segments.length) {
            out.add(new PathValue(prefix, current));
            return;
        }
        String seg = segments[idx];
        if (seg.endsWith("[*]")) {
            String arrayName = seg.substring(0, seg.length() - 3);
            String base = prefix.isEmpty() ? arrayName : prefix + "." + arrayName;
            JsonNode arr = current == null ? null : current.get(arrayName);
            if (arr != null && arr.isArray()) {
                for (int i = 0; i < arr.size(); i++) {
                    collectTargets(arr.get(i), segments, idx + 1, base + "[" + i + "]", out);
                }
            } else {
                out.add(new PathValue(base, arr));
            }
        } else {
            String nextPath = prefix.isEmpty() ? seg : prefix + "." + seg;
            JsonNode child = current == null ? null : current.get(seg);
            collectTargets(child, segments, idx + 1, nextPath, out);
        }
    }

    private record PathValue(String path, JsonNode node) {}

    public static class Config {
        private boolean requireKey = true;
        private boolean enforceInputSchema = true;
        private List<Rule> rules = List.of();

        public boolean isRequireKey() { return requireKey; }
        public void setRequireKey(boolean requireKey) { this.requireKey = requireKey; }

        public boolean isEnforceInputSchema() { return enforceInputSchema; }
        public void setEnforceInputSchema(boolean enforceInputSchema) { this.enforceInputSchema = enforceInputSchema; }

        public List<Rule> getRules() { return rules; }
        public void setRules(List<Rule> rules) { this.rules = rules == null ? List.of() : rules; }
    }

    public static class Rule {
        private String field;
        private Double min;
        private Double max;
        private Boolean notEmpty;
        private String regex;
        private List<String> allowedValues;

        public String getField() { return field; }
        public void setField(String field) { this.field = field; }

        public Double getMin() { return min; }
        public void setMin(Double min) { this.min = min; }

        public Double getMax() { return max; }
        public void setMax(Double max) { this.max = max; }

        public Boolean getNotEmpty() { return notEmpty; }
        public void setNotEmpty(Boolean notEmpty) { this.notEmpty = notEmpty; }

        public String getRegex() { return regex; }
        public void setRegex(String regex) { this.regex = regex; }

        public List<String> getAllowedValues() { return allowedValues; }
        public void setAllowedValues(List<String> allowedValues) { this.allowedValues = allowedValues; }
    }
}
