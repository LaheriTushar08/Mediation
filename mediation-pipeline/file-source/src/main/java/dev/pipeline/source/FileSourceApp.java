package dev.pipeline.source;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.pipeline.common.Env;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.Topics;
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
 * Watches a directory for newline-delimited JSON files and publishes every line to a Kafka topic.
 *
 * <ul>
 *   <li>The Kafka key is taken from {@code KEY_FIELD} of the JSON line (default subscriberId), so all records of
 *       one subscriber land in the same partition and keep their order.</li>
 *   <li>Lines that are not valid JSON, or lack the key field, go to the parse-errors topic.</li>
 *   <li>Each finished file is moved to the archive directory.</li>
 * </ul>
 *
 * The same program loads reference data: run it with TARGET_TOPIC=ref-offers KEY_FIELD=offerId.
 */
public class FileSourceApp {

    private static final Logger log = LoggerFactory.getLogger(FileSourceApp.class);

    public static void main(String[] args) throws Exception {
        Path sourceDir = Path.of(Env.get("SOURCE_DIR", "data/inbox"));
        Path archiveDir = Path.of(Env.get("ARCHIVE_DIR", "data/archive"));
        String targetTopic = Env.get("TARGET_TOPIC", Topics.RAW_USAGE);
        String keyField = Env.get("KEY_FIELD", "subscriberId");
        long pollMs = Env.getLong("POLL_SECONDS", 3) * 1000;
        boolean once = Env.getBoolean("ONCE", false);

        Files.createDirectories(sourceDir);
        Files.createDirectories(archiveDir);
        log.info("Watching {} -> topic '{}' (key field '{}', once={})", sourceDir.toAbsolutePath(), targetTopic, keyField, once);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            boolean running = true;
            while (running) {
                for (Path file : listInputFiles(sourceDir)) {
                    process(file, archiveDir, producer, targetTopic, keyField);
                }
                if (once) {
                    running = false;
                } else {
                    Thread.sleep(pollMs);
                }
            }
        }
    }

    static void process(Path file, Path archiveDir, KafkaProducer<String, String> producer,
                        String targetTopic, String keyField) throws IOException {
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
            try {
                JsonNode json = JsonSerde.MAPPER.readTree(line);
                if (!json.isObject()) {
                    problem = "line is not a JSON object";
                } else if (!json.path(keyField).isTextual() || json.path(keyField).asText().isBlank()) {
                    problem = "missing key field '" + keyField + "'";
                } else {
                    key = json.path(keyField).asText();
                }
            } catch (JsonProcessingException e) {
                problem = "invalid JSON: " + e.getOriginalMessage();
            }

            if (problem == null) {
                ProducerRecord<String, String> record = new ProducerRecord<>(targetTopic, key, line);
                record.headers().add("source-file", fileName.getBytes(StandardCharsets.UTF_8));
                record.headers().add("source-line", String.valueOf(lineNumber).getBytes(StandardCharsets.UTF_8));
                producer.send(record);
                sent++;
            } else {
                ObjectNode error = JsonSerde.MAPPER.createObjectNode();
                error.put("file", fileName);
                error.put("line", lineNumber);
                error.put("reason", problem);
                error.put("raw", line);
                producer.send(new ProducerRecord<>(Topics.PARSE_ERRORS, fileName, error.toString()));
                rejected++;
            }
        }
        producer.flush();

        Path target = archiveDir.resolve(System.currentTimeMillis() + "-" + fileName);
        Files.move(file, target, StandardCopyOption.REPLACE_EXISTING);
        log.info("{}: published {} record(s), {} rejected -> archived as {}", fileName, sent, rejected, target.getFileName());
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

    private static Properties producerProps() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.get("KAFKA_BOOTSTRAP", "localhost:9092"));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        return props;
    }
}
