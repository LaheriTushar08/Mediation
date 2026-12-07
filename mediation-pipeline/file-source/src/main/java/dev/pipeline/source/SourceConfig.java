package dev.pipeline.source;

import dev.pipeline.common.Env;

/** YAML configuration model for the file-source ingestion service. */
public class SourceConfig {

    private String bootstrapServers = "localhost:9092";
    private String inputDir = "data/inbox";
    private String archiveDir = "data/archive";
    private String schemaFile;
    private String keyField;
    private String targetTopic;
    private String errorTopic = "parse-errors";
    private long pollSeconds = 3;
    private boolean once = false;

    public void validate() {
        if (schemaFile == null || schemaFile.isBlank()) {
            throw new IllegalArgumentException("source config requires 'schemaFile'");
        }
        if (keyField == null || keyField.isBlank()) {
            throw new IllegalArgumentException("source config requires 'keyField'");
        }
        if (targetTopic == null || targetTopic.isBlank()) {
            throw new IllegalArgumentException("source config requires 'targetTopic'");
        }
    }

    public String effectiveBootstrapServers() {
        return Env.get("KAFKA_BOOTSTRAP", bootstrapServers);
    }

    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

    public String getInputDir() { return inputDir; }
    public void setInputDir(String inputDir) { this.inputDir = inputDir; }

    public String getArchiveDir() { return archiveDir; }
    public void setArchiveDir(String archiveDir) { this.archiveDir = archiveDir; }

    public String getSchemaFile() { return schemaFile; }
    public void setSchemaFile(String schemaFile) { this.schemaFile = schemaFile; }

    public String getKeyField() { return keyField; }
    public void setKeyField(String keyField) { this.keyField = keyField; }

    public String getTargetTopic() { return targetTopic; }
    public void setTargetTopic(String targetTopic) { this.targetTopic = targetTopic; }

    public String getErrorTopic() { return errorTopic; }
    public void setErrorTopic(String errorTopic) { this.errorTopic = errorTopic; }

    public long getPollSeconds() { return pollSeconds; }
    public void setPollSeconds(long pollSeconds) { this.pollSeconds = pollSeconds; }

    public boolean isOnce() { return once; }
    public void setOnce(boolean once) { this.once = once; }
}
