package dev.pipeline.sink;

import dev.pipeline.common.Env;
import dev.pipeline.common.Topics;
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
 * Consumes a topic and writes its records, in batches, to newline-delimited JSON files.
 *
 * <p>Delivery is at-least-once: offsets are committed only after the batch file has been written (to a .tmp
 * file first, then atomically renamed so readers never see a half-written file).
 */
public class FileSinkApp {

    private static final Logger log = LoggerFactory.getLogger(FileSinkApp.class);
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS");

    public static void main(String[] args) throws Exception {
        String topic = Env.get("SINK_TOPIC", Topics.USAGE_SUMMARY);
        Path outDir = Path.of(Env.get("OUT_DIR", "data/outbox"));
        String prefix = Env.get("FILE_PREFIX", "summary");
        long flushMs = Env.getLong("FLUSH_SECONDS", 10) * 1000;
        Files.createDirectories(outDir);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    main.join(5000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));

            consumer.subscribe(List.of(topic));
            log.info("Consuming '{}' -> {} (flush every {}s)", topic, outDir.toAbsolutePath(), flushMs / 1000);

            List<String> buffer = new ArrayList<>();
            long lastFlush = System.currentTimeMillis();
            try {
                while (true) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                    for (ConsumerRecord<String, String> r : records) {
                        if (r.value() != null) {
                            buffer.add(r.value());
                        }
                    }
                    if (!buffer.isEmpty() && System.currentTimeMillis() - lastFlush >= flushMs) {
                        flush(buffer, outDir, prefix);
                        consumer.commitSync();
                        buffer.clear();
                        lastFlush = System.currentTimeMillis();
                    }
                }
            } catch (WakeupException e) {
                if (!buffer.isEmpty()) {
                    flush(buffer, outDir, prefix);
                    consumer.commitSync();
                }
            }
        }
    }

    static void flush(List<String> lines, Path outDir, String prefix) throws IOException {
        String name = prefix + "-" + LocalDateTime.now().format(STAMP) + ".ndjson";
        Path tmp = outDir.resolve(name + ".tmp");
        Files.write(tmp, lines, StandardCharsets.UTF_8);
        Files.move(tmp, outDir.resolve(name), StandardCopyOption.ATOMIC_MOVE);
        log.info("Wrote {} record(s) to {}", lines.size(), name);
    }

    private static Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Env.get("KAFKA_BOOTSTRAP", "localhost:9092"));
        props.put(ConsumerConfig.GROUP_ID_CONFIG, Env.get("GROUP_ID", "file-sink"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }
}
