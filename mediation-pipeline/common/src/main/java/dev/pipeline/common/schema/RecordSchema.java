package dev.pipeline.common.schema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * User-defined record schema loaded from YAML or JSON.
 *
 * <p>Used uniformly across the pipeline:
 * <ul>
 *   <li>{@code file-source} validates and normalizes incoming file lines into canonical JSON records.</li>
 *   <li>{@code stream-processor} validates input records against {@code inputSchema} and projects/validates
 *       final outgoing records against {@code outputSchema}.</li>
 *   <li>{@code file-sink} optionally validates/projects outgoing records before writing files.</li>
 * </ul>
 */
public class RecordSchema {

    private String name = "record";
    private String description;
    private boolean strict = false;
    private List<FieldSpec> fields = List.of();

    public static RecordSchema load(Path file) throws IOException {
        RecordSchema schema = YamlLoader.load(file, RecordSchema.class);
        schema.verifyDefinition();
        return schema;
    }

    public void verifyDefinition() {
        if (fields == null || fields.isEmpty()) {
            throw new IllegalArgumentException("Schema '" + name + "' must declare at least one field");
        }
        verifyFields(fields, name);
    }

    private static void verifyFields(List<FieldSpec> specs, String parentPath) {
        Set<String> names = new HashSet<>();
        for (FieldSpec f : specs) {
            if (f.getName() == null || f.getName().isBlank()) {
                throw new IllegalArgumentException("Field with blank name in " + parentPath);
            }
            if (!names.add(f.getName())) {
                throw new IllegalArgumentException("Duplicate field '" + f.getName() + "' in " + parentPath);
            }
            if (f.getType() == null) {
                throw new IllegalArgumentException("Field '" + f.getName() + "' is missing 'type' in " + parentPath);
            }
            if (f.getType() == FieldType.OBJECT) {
                if (f.getFields().isEmpty()) {
                    throw new IllegalArgumentException("Object field '" + f.getName() + "' must declare nested 'fields'");
                }
                verifyFields(f.getFields(), parentPath + "." + f.getName());
            } else if (f.getType() == FieldType.ARRAY) {
                if (f.getElementType() == null && f.getFields().isEmpty()) {
                    throw new IllegalArgumentException("Array field '" + f.getName()
                            + "' must declare either 'fields' (object items) or 'elementType' (scalar items)");
                }
                if (!f.getFields().isEmpty()) {
                    verifyFields(f.getFields(), parentPath + "." + f.getName() + "[]");
                }
            }
        }
    }

    public boolean hasField(String fieldName) {
        return findField(fieldName).isPresent();
    }

    public Optional<FieldSpec> findField(String fieldName) {
        return fields.stream().filter(f -> f.getName().equals(fieldName)).findFirst();
    }

    /**
     * Validates {@code node} against this schema and fills in any declared {@code defaultValue}s.
     * Extra fields not declared in the schema are preserved when {@code strict == false}.
     */
    public ValidationResult validateAndNormalize(JsonNode node) {
        return validateObject(node, fields, strict, false, "");
    }

    /**
     * Projects {@code node} strictly onto the fields declared in this schema (in schema order),
     * applying defaults and validating every field's type. Ideal for shaping final output records.
     */
    public ValidationResult project(JsonNode node) {
        return validateObject(node, fields, false, true, "");
    }

    private static ValidationResult validateObject(
            JsonNode node, List<FieldSpec> specs, boolean strictMode, boolean dropUndeclared, String prefix) {
        if (node == null || !node.isObject()) {
            return ValidationResult.invalid((prefix.isEmpty() ? "record" : prefix) + " is not a JSON object");
        }

        ObjectNode out = JsonSerde.MAPPER.createObjectNode();
        Set<String> declared = new HashSet<>();

        for (FieldSpec spec : specs) {
            declared.add(spec.getName());
            String path = prefix.isEmpty() ? spec.getName() : prefix + "." + spec.getName();
            JsonNode raw = node.get(spec.getName());

            if (raw == null || raw.isNull()) {
                if (spec.getDefaultValue() != null && !spec.getDefaultValue().isNull()) {
                    raw = spec.getDefaultValue().deepCopy();
                } else if (spec.isRequired()) {
                    return ValidationResult.invalid("missing required field '" + path + "'");
                } else {
                    continue;
                }
            }

            ValidationResult checked = validateValue(raw, spec, strictMode, dropUndeclared, path);
            if (!checked.valid()) {
                return checked;
            }
            out.set(spec.getName(), checked.record());
        }

        if (!dropUndeclared) {
            Iterator<String> names = node.fieldNames();
            while (names.hasNext()) {
                String existing = names.next();
                if (!declared.contains(existing)) {
                    if (strictMode) {
                        String path = prefix.isEmpty() ? existing : prefix + "." + existing;
                        return ValidationResult.invalid("unexpected field '" + path + "'");
                    }
                    out.set(existing, node.get(existing).deepCopy());
                }
            }
        }

        return ValidationResult.ok(out);
    }

    private static ValidationResult validateValue(
            JsonNode value, FieldSpec spec, boolean strictMode, boolean dropUndeclared, String path) {
        return switch (spec.getType()) {
            case STRING -> {
                if (!value.isTextual()) {
                    yield ValidationResult.invalid("field '" + path + "' must be a string");
                }
                if (spec.isRequired() && !spec.isAllowEmpty() && value.asText().isBlank()) {
                    yield ValidationResult.invalid("field '" + path + "' must not be blank");
                }
                yield ValidationResult.ok(value);
            }
            case LONG -> {
                if (!value.isIntegralNumber()) {
                    yield ValidationResult.invalid("field '" + path + "' must be an integer/long");
                }
                yield ValidationResult.ok(value);
            }
            case DOUBLE -> {
                if (!value.isNumber()) {
                    yield ValidationResult.invalid("field '" + path + "' must be a number");
                }
                yield ValidationResult.ok(value);
            }
            case BOOLEAN -> {
                if (!value.isBoolean()) {
                    yield ValidationResult.invalid("field '" + path + "' must be a boolean");
                }
                yield ValidationResult.ok(value);
            }
            case TIMESTAMP -> {
                if (!value.isTextual()) {
                    yield ValidationResult.invalid("field '" + path + "' must be an ISO-8601 timestamp string");
                }
                try {
                    Instant.parse(value.asText());
                } catch (DateTimeParseException e) {
                    yield ValidationResult.invalid("field '" + path + "' is not a valid ISO-8601 timestamp");
                }
                yield ValidationResult.ok(value);
            }
            case OBJECT -> validateObject(value, spec.getFields(), strictMode, dropUndeclared, path);
            case ARRAY -> {
                if (!value.isArray()) {
                    yield ValidationResult.invalid("field '" + path + "' must be an array");
                }
                if (spec.isRequired() && !spec.isAllowEmpty() && value.isEmpty()) {
                    yield ValidationResult.invalid("field '" + path + "' must be a non-empty array");
                }
                ArrayNode normalizedArray = JsonSerde.MAPPER.createArrayNode();
                for (int i = 0; i < value.size(); i++) {
                    String itemPath = path + "[" + i + "]";
                    JsonNode item = value.get(i);
                    ValidationResult itemResult;
                    if (!spec.getFields().isEmpty()) {
                        itemResult = validateObject(item, spec.getFields(), strictMode, dropUndeclared, itemPath);
                    } else {
                        FieldSpec scalarSpec = new FieldSpec(itemPath, spec.getElementType(), true);
                        scalarSpec.setAllowEmpty(spec.isAllowEmpty());
                        itemResult = validateValue(item, scalarSpec, strictMode, dropUndeclared, itemPath);
                    }
                    if (!itemResult.valid()) {
                        yield itemResult;
                    }
                    normalizedArray.add(itemResult.record());
                }
                yield ValidationResult.ok(normalizedArray);
            }
        };
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public boolean isStrict() { return strict; }
    public void setStrict(boolean strict) { this.strict = strict; }

    public List<FieldSpec> getFields() { return fields; }
    public void setFields(List<FieldSpec> fields) { this.fields = fields == null ? List.of() : fields; }

    public record ValidationResult(JsonNode record, String error) {
        public boolean valid() {
            return error == null;
        }

        public static ValidationResult ok(JsonNode record) {
            return new ValidationResult(record, null);
        }

        public static ValidationResult invalid(String error) {
            return new ValidationResult(null, error);
        }
    }
}
