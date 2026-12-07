package dev.pipeline.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Kafka Serde that reads and writes Jackson {@link JsonNode} trees.
 * Has a public no-arg constructor so it can also be used as a default Serde class in Kafka Streams config.
 */
public class JsonSerde implements Serde<JsonNode> {

    public static final ObjectMapper MAPPER = new ObjectMapper();

    private final Serializer<JsonNode> serializer = (topic, data) -> {
        if (data == null) {
            return null;
        }
        try {
            return MAPPER.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new SerializationException("Cannot serialize JSON for topic " + topic, e);
        }
    };

    private final Deserializer<JsonNode> deserializer = (topic, bytes) -> {
        if (bytes == null) {
            return null;
        }
        try {
            return MAPPER.readTree(bytes);
        } catch (IOException e) {
            throw new SerializationException("Invalid JSON on topic " + topic, e);
        }
    };

    @Override
    public Serializer<JsonNode> serializer() {
        return serializer;
    }

    @Override
    public Deserializer<JsonNode> deserializer() {
        return deserializer;
    }

    public static Serde<JsonNode> instance() {
        return new JsonSerde();
    }
}
