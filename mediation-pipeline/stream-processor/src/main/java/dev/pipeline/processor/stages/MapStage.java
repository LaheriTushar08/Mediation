package dev.pipeline.processor.stages;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.processor.core.PipelineContext;
import dev.pipeline.processor.core.Stage;
import dev.pipeline.processor.core.StageOutcome;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.StringJoiner;
import org.apache.kafka.streams.kstream.KStream;

/**
 * Configurable field transformation & calculation stage.
 *
 * <p>Executes an ordered list of declarative {@code operations} defined in {@code processor.yaml}:
 * {@code copy}, {@code rename}, {@code set}, {@code remove}, {@code concat},
 * {@code add}, {@code subtract}, {@code multiply}, {@code divide}.
 */
public class MapStage implements Stage {

    private final String stageName;
    private final Config config;

    public MapStage(String stageName, Config config) {
        this.stageName = stageName;
        this.config = config;
        if (config == null || config.getOperations() == null || config.getOperations().isEmpty()) {
            throw new IllegalArgumentException("Map stage '" + stageName + "' requires non-empty 'operations'");
        }
    }

    @Override
    public String name() {
        return stageName;
    }

    @Override
    public KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx) {
        KStream<String, StageOutcome> outcomes = in.mapValues(this::transform);
        return StageOutcome.splitAndRoute(stageName, outcomes, ctx);
    }

    private StageOutcome transform(JsonNode record) {
        if (record == null || !record.isObject()) {
            return StageOutcome.failure(record, "record is not a JSON object");
        }
        ObjectNode out = ((ObjectNode) record).deepCopy();

        for (Operation op : config.getOperations()) {
            String kind = op.getOp() == null ? "" : op.getOp().trim().toLowerCase();
            try {
                switch (kind) {
                    case "copy" -> {
                        JsonNode src = out.get(op.getSource());
                        if (src != null) {
                            out.set(op.getTarget(), src.deepCopy());
                        }
                    }
                    case "rename" -> {
                        JsonNode src = out.remove(op.getSource());
                        if (src != null) {
                            out.set(op.getTarget(), src);
                        }
                    }
                    case "set" -> out.set(op.getTarget(), op.getValue() == null ? out.nullNode() : op.getValue().deepCopy());
                    case "remove" -> op.getFields().forEach(out::remove);
                    case "concat" -> {
                        StringJoiner joiner = new StringJoiner(op.getSeparator());
                        for (String token : op.getOperands()) {
                            JsonNode field = out.get(token);
                            joiner.add(field != null && !field.isNull() ? field.asText() : token);
                        }
                        out.put(op.getTarget(), joiner.toString());
                    }
                    case "add", "subtract", "multiply", "divide" -> {
                        if (op.getOperands().size() != 2) {
                            return StageOutcome.failure(record,
                                    "math op '" + kind + "' requires exactly 2 operands for target '" + op.getTarget() + "'");
                        }
                        BigDecimal left = resolveNumber(out, op.getOperands().get(0));
                        BigDecimal right = resolveNumber(out, op.getOperands().get(1));
                        int scale = op.getScale();
                        BigDecimal res = switch (kind) {
                            case "add" -> left.add(right).setScale(scale, RoundingMode.HALF_UP);
                            case "subtract" -> left.subtract(right).setScale(scale, RoundingMode.HALF_UP);
                            case "multiply" -> left.multiply(right).setScale(scale, RoundingMode.HALF_UP);
                            default -> {
                                if (right.compareTo(BigDecimal.ZERO) == 0) {
                                    throw new ArithmeticException("division by zero for target '" + op.getTarget() + "'");
                                }
                                yield left.divide(right, scale, RoundingMode.HALF_UP);
                            }
                        };
                        if (scale == 0) {
                            out.put(op.getTarget(), res.longValue());
                        } else {
                            out.put(op.getTarget(), res.doubleValue());
                        }
                    }
                    default -> {
                        return StageOutcome.failure(record, "unsupported map operation '" + kind + "'");
                    }
                }
            } catch (Exception e) {
                return StageOutcome.failure(record, e.getMessage());
            }
        }
        return StageOutcome.success(out);
    }

    private static BigDecimal resolveNumber(ObjectNode record, String fieldOrLiteral) {
        JsonNode node = record.get(fieldOrLiteral);
        if (node != null && !node.isNull()) {
            if (!node.isNumber()) {
                throw new IllegalArgumentException("field '" + fieldOrLiteral + "' is not numeric");
            }
            return node.decimalValue();
        }
        try {
            return new BigDecimal(fieldOrLiteral);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("operand '" + fieldOrLiteral + "' is neither an existing numeric field nor a number");
        }
    }

    public static class Config {
        private List<Operation> operations = List.of();

        public List<Operation> getOperations() { return operations; }
        public void setOperations(List<Operation> operations) { this.operations = operations == null ? List.of() : operations; }
    }

    public static class Operation {
        private String op;
        private String source;
        private String target;
        private JsonNode value;
        private List<String> operands = List.of();
        private List<String> fields = List.of();
        private String separator = ":";
        private int scale = 6;

        public String getOp() { return op; }
        public void setOp(String op) { this.op = op; }

        public String getSource() { return source; }
        public void setSource(String source) { this.source = source; }

        public String getTarget() { return target; }
        public void setTarget(String target) { this.target = target; }

        public JsonNode getValue() { return value; }
        public void setValue(JsonNode value) { this.value = value; }

        public List<String> getOperands() { return operands; }
        public void setOperands(List<String> operands) { this.operands = operands == null ? List.of() : operands; }

        public List<String> getFields() { return fields; }
        public void setFields(List<String> fields) { this.fields = fields == null ? List.of() : fields; }

        public String getSeparator() { return separator; }
        public void setSeparator(String separator) { this.separator = separator; }

        public int getScale() { return scale; }
        public void setScale(int scale) { this.scale = scale; }
    }
}
