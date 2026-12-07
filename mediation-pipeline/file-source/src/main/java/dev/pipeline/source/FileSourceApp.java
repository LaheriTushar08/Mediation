package dev.pipeline.source;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.Env;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import dev.pipeline.common.schema.RecordSchema;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Properties;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Schema-driven file ingestion service configured via YAML ({@code --config config/source-usage.yaml}).
 *
 * <p>Reads NDJSON files from {@code inputDir}, validates and normalizes every record against {@code schemaFile},
 * extracts {@code keyField} as the Kafka partition key, and publishes canonical JSON to {@code targetTopic}.
 * Malformed JSON or schema-violating lines are routed to {@code errorTopic}.
 */
public class FileSourceApp {

    private static final Logger log = LoggerFactory.getLogger(FileSourceApp.class);

    public static void main(String[] args) throws Exception {
        Path configPath = YamlLoader.resolveConfigPath(args, "config/source-usage.yaml");
        SourceConfig config = YamlLoader.load(configPath, SourceConfig.class);
        config.validate();

        Path schemaPath = YamlLoader.resolveRelative(configPath, config.getSchemaFile());
        RecordSchema schema = RecordSchema.load(schemaPath);
        if (!schema.hasField(config.getKeyField())) {
            throw new IllegalArgumentException("keyField '" + config.getKeyField()
                    + "' is not declared in schema '" + schema.getName() + "'");
        }

        boolean runOnce = config.isOnce()
                || YamlLoader.hasFlag(args, "--once")
                || Env.getBoolean("ONCE", false);

        Path sourceDir = Path.of(config.getInputDir());
        Path archiveDir = Path.of(config.getArchiveDir());
        Files.createDirectories(sourceDir);
        Files.createDirectories(archiveDir);

        log.info("Loaded config={} schema='{}' watching={} -> topic='{}' (keyField='{}', once={})",
                configPath, schema.getName(), sourceDir.toAbsolutePath(),
                config.getTargetTopic(), config.getKeyField(), runOnce);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(config))) {
            boolean running = true;
            while (running) {
                for (Path file : listInputFiles(sourceDir)) {
                    processFile(file, archiveDir, producer, config, schema);
                }
                if (runOnce) {
                    running = false;
                } else {
                    Thread.sleep(config.getPollSeconds() * 1000L);
                }
            }
        }
    }

    static void processFile(Path file, Path archiveDir, KafkaProducer<String, String> producer,
                            SourceConfig config, RecordSchema schema) throws IOException {
        String fileName = file.getFileName().toString();
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        int sent = 0;
        int rejected = 0;

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.isBlank()) {
                continue;
            }
            int lineNumber = i + 1;
            String problem = null;
            String key = null;
            String payload = null;

            try {
                JsonNode parsed = JsonSerde.MAPPER.readTree(line);
                RecordSchema.ValidationResult validation = schema.validateAndNormalize(parsed);
                if (!validation.valid()) {
                    problem = "schema '" + schema.getName() + "': " + validation.error();
                } else {
                    JsonNode normalized = validation.record();
                    JsonNode keyNode = normalized.get(config.getKeyField());
                    if (keyNode == null || keyNode.asText().isBlank()) {
                        problem = "missing or blank keyField '" + config.getKeyField() + "'";
                    } else {
                        key = keyNode.asText();
                        payload = JsonSerde.MAPPER.writeValueAsString(normalized);
                    }
                }
            } catch (JsonProcessingException e) {
                problem = "invalid JSON: " + e.getOriginalMessage();
            }

            if (problem == null) {
                ProducerRecord<String, String> record = new ProducerRecord<>(config.getTargetTopic(), key, payload);
                record.headers().add("source-file", fileName.getBytes(StandardCharsets.UTF_8));
                record.headers().add("source-line", String.valueOf(lineNumber).getBytes(StandardCharsets.UTF_8));
                record.headers().add("schema-name", schema.getName().getBytes(StandardCharsets.UTF_8));
                producer.send(record);
                sent++;
            } else {
                ObjectNode error = JsonSerde.MAPPER.createObjectNode();
                error.put("file", fileName);
                error.put("line", lineNumber);
                error.put("schema", schema.getName());
                error.put("reason", problem);
                error.put("raw", line);
                producer.send(new ProducerRecord<>(config.getErrorTopic(), fileName, error.toString()));
                rejected++;
            }
        }
        producer.flush();

        Path target = archiveDir.resolve(System.currentTimeMillis() + "-" + fileName);
        Files.move(file, target, StandardCopyOption.REPLACE_EXISTING);
        log.info("{}: published {} record(s) to '{}', {} rejected -> archived as {}",
                fileName, sent, config.getTargetTopic(), rejected, target.getFileName());
    }

    private static List<Path> listInputFiles(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(Files::isRegularFile)
                    .filter(p -> {
                        String n = p.getFileName().toString().toLowerCase();
                        return n.endsWith(".json") || n.endsWith(".ndjson") || n.endsWith(".jsonl");
                    })
                    .sorted()
                    .toList();
        }
    }

    private static Properties producerProps(SourceConfig config) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.effectiveBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return props;
    }
}
