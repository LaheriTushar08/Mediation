package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.streams.kstream.KStream;

/**
 * One processing step. A stage receives the stream produced by the previous stage and returns the stream
 * for the next one. Records a stage rejects are handed to {@link PipelineContext#routeErrors(KStream)}
 * instead of being returned, so the main flow only ever contains "good" records.
 */
public interface Stage {

    String name();

    KStream<String, JsonNode> apply(KStream<String, JsonNode> in, PipelineContext ctx);
}
