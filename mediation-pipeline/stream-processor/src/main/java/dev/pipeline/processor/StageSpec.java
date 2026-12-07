package dev.pipeline.processor;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.YamlLoader;

/**
 * One entry in {@code processor.yaml -> stages}.
 *
 * <p>Stage settings can be placed under {@code config:} or directly alongside {@code type:} in YAML.
 */
public class StageSpec {

    private String type;
    private String name;
    private ObjectNode config = YamlLoader.JSON_MAPPER.createObjectNode();

    public String effectiveName(int index) {
        if (name != null && !name.isBlank()) {
            return name;
        }
        return (type == null ? "stage" : type.toLowerCase()) + "-" + (index + 1);
    }

    public <T> T bindConfig(Class<T> targetType) {
        try {
            return YamlLoader.JSON_MAPPER.treeToValue(config, targetType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid configuration for stage '" + type + "': " + e.getMessage(), e);
        }
    }

    @JsonAnySetter
    public void putExtraProperty(String key, JsonNode value) {
        if (value != null) {
            config.set(key, value);
        }
    }

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public ObjectNode getConfig() { return config; }
    public void setConfig(JsonNode node) {
        if (node != null && node.isObject()) {
            this.config.setAll((ObjectNode) node);
        }
    }
}
