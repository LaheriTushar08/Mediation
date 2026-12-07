package dev.pipeline.processor;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Extracts event-time from a configurable ISO-8601 timestamp field (or epoch-millis numeric field)
 * declared in {@code processor.yaml -> eventTimeField}, falling back to the Kafka record timestamp.
 */
public class FieldTimestampExtractor implements TimestampExtractor {

    private final String fieldName;

    public FieldTimestampExtractor(String fieldName) {
        this.fieldName = fieldName;
    }

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (fieldName != null && !fieldName.isBlank() && record.value() instanceof JsonNode node) {
            JsonNode ts = node.get(fieldName);
            if (ts != null) {
                if (ts.isIntegralNumber()) {
                    return ts.asLong();
                }
                if (ts.isTextual()) {
                    try {
                        return Instant.parse(ts.asText()).toEpochMilli();
                    } catch (DateTimeParseException ignored) {
                        // fall through to Kafka record timestamp
                    }
                }
            }
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
