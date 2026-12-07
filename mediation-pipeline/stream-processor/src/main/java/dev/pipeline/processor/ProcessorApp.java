package dev.pipeline.processor;

import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import dev.pipeline.processor.core.PipelineBuilder;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for the configurable stream-processor service ({@code --config config/processor.yaml}).
 */
public class ProcessorApp {

    private static final Logger log = LoggerFactory.getLogger(ProcessorApp.class);

    public static void main(String[] args) throws Exception {
        Path configPath = YamlLoader.resolveConfigPath(args, "config/processor.yaml");
        PipelineBuilder pipelineBuilder = PipelineBuilder.fromConfigFile(configPath);
        PipelineConfig config = pipelineBuilder.config();
        Topology topology = pipelineBuilder.build();

        log.info("Loaded config={} appId={} stages={}",
                configPath,
                config.getApplicationId(),
                config.getStages().stream().map(StageSpec::getType).toList());
        log.info("Topology:\n{}", topology.describe());

        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        CountDownLatch stopped = new CountDownLatch(1);
        streams.setUncaughtExceptionHandler(e -> {
            log.error("Stream thread failed, shutting down", e);
            stopped.countDown();
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            stopped.countDown();
        }));

        streams.start();
        stopped.await();
    }

    public static Properties streamsProperties(PipelineConfig config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, config.getApplicationId());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.effectiveBootstrapServers());
        props.put(StreamsConfig.STATE_DIR_CONFIG, config.effectiveStateDir());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JsonSerde.class);
        props.put("default.deserialization.exception.handler", LogAndContinueExceptionHandler.class);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, config.getCommitIntervalMs());
        return props;
    }
}
