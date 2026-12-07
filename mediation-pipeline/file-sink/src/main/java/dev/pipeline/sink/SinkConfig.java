package dev.pipeline.sink;

import dev.pipeline.common.Env;

/** YAML configuration model for the file-sink egress service. */
public class SinkConfig {

    private String bootstrapServers = "localhost:9092";
    private String groupId = "file-sink";
    private String topic;
    private String outputDir = "data/outbox";
    private String filePrefix = "output";
    private long flushSeconds = 10;
    private String schemaFile;

    public void validate() {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("sink config requires 'topic'");
        }
    }

    public String effectiveBootstrapServers() {
        return Env.get("KAFKA_BOOTSTRAP", bootstrapServers);
    }

    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

    public String getGroupId() { return groupId; }
    public void setGroupId(String groupId) { this.groupId = groupId; }

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }

    public String getOutputDir() { return outputDir; }
    public void setOutputDir(String outputDir) { this.outputDir = outputDir; }

    public String getFilePrefix() { return filePrefix; }
    public void setFilePrefix(String filePrefix) { this.filePrefix = filePrefix; }

    public long getFlushSeconds() { return flushSeconds; }
    public void setFlushSeconds(long flushSeconds) { this.flushSeconds = flushSeconds; }

    public String getSchemaFile() { return schemaFile; }
    public void setSchemaFile(String schemaFile) { this.schemaFile = schemaFile; }
}
