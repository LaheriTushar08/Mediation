package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.PipelineConfig;
import dev.pipeline.processor.UsageTimestampExtractor;
import dev.pipeline.processor.stages.AggregateStage;
import dev.pipeline.processor.stages.DedupeStage;
import dev.pipeline.processor.stages.EnrichStage;
import dev.pipeline.processor.stages.MapStage;
import dev.pipeline.processor.stages.SplitStage;
import dev.pipeline.processor.stages.ValidateStage;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Turns the configured list of stage names into a Kafka Streams topology:
 * input topic -> stage 1 -> stage 2 -> ... -> output topic, with every stage's rejects merged into one error topic.
 */
public class PipelineBuilder {

    private final PipelineConfig config;

    public PipelineBuilder(PipelineConfig config) {
        this.config = config;
    }

    public Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        PipelineContext ctx = new PipelineContext(builder, config);

        KStream<String, JsonNode> stream = builder
                .stream(config.inputTopic(),
                        Consumed.with(Serdes.String(), JsonSerde.instance())
                                .withTimestampExtractor(new UsageTimestampExtractor()))
                // tombstones / unreadable values carry no data for this pipeline
                .filter((key, value) -> value != null);

        for (String stageName : config.stages()) {
            stream = createStage(stageName).apply(stream, ctx);
        }

        stream.to(config.outputTopic(), Produced.with(Serdes.String(), JsonSerde.instance()));
        ctx.mergedErrors().ifPresent(errors ->
                errors.to(config.errorTopic(), Produced.with(Serdes.String(), JsonSerde.instance())));

        return builder.build();
    }

    static Stage createStage(String name) {
        return switch (name.toLowerCase()) {
            case "validate" -> new ValidateStage();
            case "split" -> new SplitStage();
            case "dedupe" -> new DedupeStage();
            case "enrich" -> new EnrichStage();
            case "map" -> new MapStage();
            case "aggregate" -> new AggregateStage();
            default -> throw new IllegalArgumentException("Unknown stage '" + name
                    + "'. Available: validate, split, dedupe, enrich, map, aggregate");
        };
    }
}
