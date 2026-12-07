package dev.pipeline.common.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import org.junit.jupiter.api.Test;

class RecordSchemaTest {

    private static final String SCHEMA_YAML = """
            name: usage-cdr
            strict: false
            fields:
              - name: sessionId
                type: string
              - name: subscriberId
                type: string
              - name: timestamp
                type: timestamp
              - name: currency
                type: string
                required: false
                defaultValue: "USD"
              - name: usages
                type: array
                fields:
                  - name: serviceId
                    type: string
                  - name: bytes
                    type: long
            """;

    @Test
    void validatesNestedArrayAndAppliesDefaults() throws Exception {
        RecordSchema schema = YamlLoader.loadString(SCHEMA_YAML, RecordSchema.class);
        schema.verifyDefinition();

        JsonNode record = JsonSerde.MAPPER.readTree("""
                {"sessionId":"s1","subscriberId":"sub-1","timestamp":"2026-01-15T10:00:00Z",
                 "usages":[{"serviceId":"data","bytes":1024}],"extra":"kept"}""");

        RecordSchema.ValidationResult result = schema.validateAndNormalize(record);
        assertTrue(result.valid());
        assertEquals("USD", result.record().path("currency").asText());
        assertEquals("kept", result.record().path("extra").asText());

        RecordSchema.ValidationResult projected = schema.project(record);
        assertTrue(projected.valid());
        assertTrue(projected.record().get("extra") == null);
    }

    @Test
    void rejectsWrongTypesAndMissingFields() throws Exception {
        RecordSchema schema = YamlLoader.loadString(SCHEMA_YAML, RecordSchema.class);

        JsonNode badBytes = JsonSerde.MAPPER.readTree("""
                {"sessionId":"s1","subscriberId":"sub-1","timestamp":"2026-01-15T10:00:00Z",
                 "usages":[{"serviceId":"data","bytes":"not-a-long"}]}""");

        RecordSchema.ValidationResult r1 = schema.validateAndNormalize(badBytes);
        assertFalse(r1.valid());
        assertTrue(r1.error().contains("usages[0].bytes"));

        JsonNode badTs = JsonSerde.MAPPER.readTree("""
                {"sessionId":"s1","subscriberId":"sub-1","timestamp":"yesterday",
                 "usages":[{"serviceId":"data","bytes":10}]}""");
        assertFalse(schema.validateAndNormalize(badTs).valid());
    }
}
