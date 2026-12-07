package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.schema.RecordSchema;
import dev.pipeline.processor.PipelineConfig;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Shared context during topology assembly: holds the builder, config, loaded input/output schemas,
 * reusable GlobalKTables, and all stage error branches.
 */
public class PipelineContext {

    private final StreamsBuilder builder;
    private final PipelineConfig config;
    private final RecordSchema inputSchema;
    private final RecordSchema outputSchema;
    private final List<KStream<String, JsonNode>> errorStreams = new ArrayList<>();
    private final Map<String, GlobalKTable<String, JsonNode>> globalTables = new HashMap<>();

    public PipelineContext(StreamsBuilder builder, PipelineConfig config,
                           RecordSchema inputSchema, RecordSchema outputSchema) {
        this.builder = builder;
        this.config = config;
        this.inputSchema = inputSchema;
        this.outputSchema = outputSchema;
    }

    public StreamsBuilder builder() { return builder; }
    public PipelineConfig config() { return config; }
    public RecordSchema inputSchema() { return inputSchema; }
    public RecordSchema outputSchema() { return outputSchema; }

    public GlobalKTable<String, JsonNode> globalTable(String topic, String storeName) {
        return globalTables.computeIfAbsent(topic, t -> builder.globalTable(
                t,
                Consumed.with(Serdes.String(), JsonSerde.instance()),
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as(storeName)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(JsonSerde.instance())));
    }

    public void routeErrors(KStream<String, JsonNode> errors) {
        errorStreams.add(errors);
    }

    public Optional<KStream<String, JsonNode>> mergedErrors() {
        return errorStreams.stream().reduce(KStream::merge);
    }
}
