package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.processor.PipelineConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

/** Shared state while the topology is being built: the builder, the config and the collected error streams. */
public class PipelineContext {

    private final StreamsBuilder builder;
    private final PipelineConfig config;
    private final List<KStream<String, JsonNode>> errorStreams = new ArrayList<>();

    public PipelineContext(StreamsBuilder builder, PipelineConfig config) {
        this.builder = builder;
        this.config = config;
    }

    public StreamsBuilder builder() {
        return builder;
    }

    public PipelineConfig config() {
        return config;
    }

    /** Registers a stream of rejected records; all of them end up in the dead-letter topic. */
    public void routeErrors(KStream<String, JsonNode> errors) {
        errorStreams.add(errors);
    }

    /** All error streams merged into one (empty if no stage rejected anything). */
    public Optional<KStream<String, JsonNode>> mergedErrors() {
        return errorStreams.stream().reduce(KStream::merge);
    }
}
