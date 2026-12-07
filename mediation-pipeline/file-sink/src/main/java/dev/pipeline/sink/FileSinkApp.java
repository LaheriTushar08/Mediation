package dev.pipeline.sink;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import dev.pipeline.common.schema.RecordSchema;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configurable file-sink service ({@code --config config/sink.yaml}).
 *
 * <p>Consumes {@code topic}, optionally projects/validates records against {@code schemaFile},
 * and writes atomic NDJSON batch files to {@code outputDir} before committing Kafka offsets.
 */
public class FileSinkApp {

    private static final Logger log = LoggerFactory.getLogger(FileSinkApp.class);
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS");

    public static void main(String[] args) throws Exception {
        Path configPath = YamlLoader.resolveConfigPath(args, "config/sink.yaml");
        SinkConfig config = YamlLoader.load(configPath, SinkConfig.class);
        config.validate();

        RecordSchema outputSchema = null;
        if (config.getSchemaFile() != null && !config.getSchemaFile().isBlank()) {
            outputSchema = RecordSchema.load(YamlLoader.resolveRelative(configPath, config.getSchemaFile()));
        }

        Path outDir = Path.of(config.getOutputDir());
        Files.createDirectories(outDir);
        long flushMs = config.getFlushSeconds() * 1000L;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(config))) {
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    main.join(5000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));

            consumer.subscribe(List.of(config.getTopic()));
            log.info("Loaded config={} consuming='{}' -> {} (schema={}, flush={}s)",
                    configPath, config.getTopic(), outDir.toAbsolutePath(),
                    outputSchema == null ? "none" : outputSchema.getName(), config.getFlushSeconds());

            List<String> buffer = new ArrayList<>();
            long lastFlush = System.currentTimeMillis();
            try {
                while (true) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> r : records) {
                        if (r.value() == null) {
                            continue;
                        }
                        String formatted = formatRecord(r.value(), outputSchema);
                        if (formatted != null) {
                            buffer.add(formatted);
                        }
                    }
                    if (!buffer.isEmpty() && System.currentTimeMillis() - lastFlush >= flushMs) {
                        flush(buffer, outDir, config.getFilePrefix());
                        consumer.commitSync();
                        buffer.clear();
                        lastFlush = System.currentTimeMillis();
                    }
                }
            } catch (WakeupException e) {
                if (!buffer.isEmpty()) {
                    flush(buffer, outDir, config.getFilePrefix());
                    consumer.commitSync();
                }
            }
        }
    }

    static String formatRecord(String rawValue, RecordSchema schema) {
        if (schema == null) {
            return rawValue;
        }
        try {
            JsonNode parsed = JsonSerde.MAPPER.readTree(rawValue);
            RecordSchema.ValidationResult projected = schema.project(parsed);
            if (!projected.valid()) {
                log.warn("Skipping record that violates output schema '{}': {}", schema.getName(), projected.error());
                return null;
            }
            return JsonSerde.MAPPER.writeValueAsString(projected.record());
        } catch (IOException e) {
            log.warn("Skipping unreadable JSON record on sink topic: {}", e.getMessage());
            return null;
        }
    }

    static void flush(List<String> lines, Path outDir, String prefix) throws IOException {
        String name = prefix + "-" + LocalDateTime.now().format(STAMP) + ".ndjson";
        Path tmp = outDir.resolve(name + ".tmp");
        Files.write(tmp, lines, StandardCharsets.UTF_8);
        Files.move(tmp, outDir.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        log.info("Wrote {} record(s) to {}", lines.size(), name);
    }

    private static Properties consumerProps(SinkConfig config) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.effectiveBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }
}
