package dev.pipeline.processor;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/** Uses the record's own "timestamp" field as event time, falling back to the Kafka record timestamp. */
public class UsageTimestampExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof JsonNode node) {
            JsonNode ts = node.get("timestamp");
            if (ts != null && ts.isTextual()) {
                try {
                    return Instant.parse(ts.asText()).toEpochMilli();
                } catch (DateTimeParseException ignored) {
                    // fall through to the Kafka timestamp
                }
            }
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
