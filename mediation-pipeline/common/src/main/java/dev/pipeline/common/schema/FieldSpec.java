package dev.pipeline.common.schema;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * Describes a single field inside a {@link RecordSchema}.
 *
 * <ul>
 *   <li>For {@code OBJECT} or an {@code ARRAY} of objects, {@link #getFields()} defines the nested structure.</li>
 *   <li>For an {@code ARRAY} of scalar values, {@link #getElementType()} defines the item type.</li>
 * </ul>
 */
public class FieldSpec {

    private String name;
    private FieldType type = FieldType.STRING;
    private boolean required = true;
    private boolean allowEmpty = false;
    private JsonNode defaultValue;
    private FieldType elementType;
    private List<FieldSpec> fields = List.of();

    public FieldSpec() {
    }

    public FieldSpec(String name, FieldType type, boolean required) {
        this.name = name;
        this.type = type;
        this.required = required;
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public FieldType getType() { return type; }
    public void setType(FieldType type) { this.type = type; }

    public boolean isRequired() { return required; }
    public void setRequired(boolean required) { this.required = required; }

    public boolean isAllowEmpty() { return allowEmpty; }
    public void setAllowEmpty(boolean allowEmpty) { this.allowEmpty = allowEmpty; }

    public JsonNode getDefaultValue() { return defaultValue; }
    public void setDefaultValue(JsonNode defaultValue) { this.defaultValue = defaultValue; }

    public FieldType getElementType() { return elementType; }
    public void setElementType(FieldType elementType) { this.elementType = elementType; }

    public List<FieldSpec> getFields() { return fields; }
    public void setFields(List<FieldSpec> fields) { this.fields = fields == null ? List.of() : fields; }
}
