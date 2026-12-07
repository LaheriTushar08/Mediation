package dev.pipeline.processor.core;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import dev.pipeline.common.schema.RecordSchema;
import dev.pipeline.processor.FieldTimestampExtractor;
import dev.pipeline.processor.PipelineConfig;
import dev.pipeline.processor.StageSpec;
import dev.pipeline.processor.stages.AggregateStage;
import dev.pipeline.processor.stages.DedupeStage;
import dev.pipeline.processor.stages.EnrichStage;
import dev.pipeline.processor.stages.MapStage;
import dev.pipeline.processor.stages.SplitStage;
import dev.pipeline.processor.stages.ValidateStage;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Compiles a {@link PipelineConfig} and its associated input/output {@link RecordSchema}s
 * into an executable Kafka Streams {@link Topology}.
 */
public class PipelineBuilder {

    private final PipelineConfig config;
    private final RecordSchema inputSchema;
    private final RecordSchema outputSchema;

    public PipelineBuilder(PipelineConfig config, RecordSchema inputSchema, RecordSchema outputSchema) {
        config.validate();
        this.config = config;
        this.inputSchema = inputSchema;
        this.outputSchema = outputSchema;
    }

    public static PipelineBuilder fromConfigFile(Path configFile) throws IOException {
        PipelineConfig cfg = YamlLoader.load(configFile, PipelineConfig.class);
        cfg.validate();

        RecordSchema inSchema = null;
        if (cfg.getInputSchemaFile() != null && !cfg.getInputSchemaFile().isBlank()) {
            inSchema = RecordSchema.load(YamlLoader.resolveRelative(configFile, cfg.getInputSchemaFile()));
        }

        RecordSchema outSchema = null;
        if (cfg.getOutputSchemaFile() != null && !cfg.getOutputSchemaFile().isBlank()) {
            outSchema = RecordSchema.load(YamlLoader.resolveRelative(configFile, cfg.getOutputSchemaFile()));
        }

        return new PipelineBuilder(cfg, inSchema, outSchema);
    }

    public PipelineConfig config() {
        return config;
    }

    public Topology build() {
        StreamsBuilder builder = new StreamsBuilder();
        PipelineContext ctx = new PipelineContext(builder, config, inputSchema, outputSchema);

        KStream<String, JsonNode> stream = builder
                .stream(config.getInputTopic(),
                        Consumed.with(Serdes.String(), JsonSerde.instance())
                                .withTimestampExtractor(new FieldTimestampExtractor(config.getEventTimeField())))
                .filter((key, value) -> value != null);

        List<StageSpec> specs = config.getStages();
        for (int i = 0; i < specs.size(); i++) {
            Stage stage = createStage(specs.get(i), i);
            stream = stage.apply(stream, ctx);
        }

        if (outputSchema != null) {
            KStream<String, StageOutcome> projected = stream.mapValues(value -> {
                RecordSchema.ValidationResult res = outputSchema.project(value);
                return res.valid()
                        ? StageOutcome.success(res.record())
                        : StageOutcome.failure(value, "output schema '" + outputSchema.getName() + "': " + res.error());
            });
            stream = StageOutcome.splitAndRoute("output-schema", projected, ctx);
        }

        stream.to(config.getOutputTopic(), Produced.with(Serdes.String(), JsonSerde.instance()));
        ctx.mergedErrors().ifPresent(errors ->
                errors.to(config.getErrorTopic(), Produced.with(Serdes.String(), JsonSerde.instance())));

        return builder.build();
    }

    static Stage createStage(StageSpec spec, int index) {
        if (spec.getType() == null || spec.getType().isBlank()) {
            throw new IllegalArgumentException("Stage at index " + index + " is missing 'type'");
        }
        String stageName = spec.effectiveName(index);
        return switch (spec.getType().trim().toLowerCase()) {
            case "validate" -> new ValidateStage(stageName, spec.bindConfig(ValidateStage.Config.class));
            case "split" -> new SplitStage(stageName, spec.bindConfig(SplitStage.Config.class));
            case "dedupe" -> new DedupeStage(stageName, spec.bindConfig(DedupeStage.Config.class));
            case "enrich" -> new EnrichStage(stageName, spec.bindConfig(EnrichStage.Config.class));
            case "map" -> new MapStage(stageName, spec.bindConfig(MapStage.Config.class));
            case "aggregate" -> new AggregateStage(stageName, spec.bindConfig(AggregateStage.Config.class));
            default -> throw new IllegalArgumentException("Unknown stage type '" + spec.getType()
                    + "'. Supported types: validate, split, dedupe, enrich, map, aggregate");
        };
    }
}
