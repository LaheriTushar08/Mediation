package dev.pipeline.processor;

import dev.pipeline.common.Env;
import java.util.List;

/** YAML configuration model for the stream-processor service ({@code config/processor.yaml}). */
public class PipelineConfig {

    private String applicationId = "mediation-processor";
    private String bootstrapServers = "localhost:9092";
    private String stateDir = System.getProperty("java.io.tmpdir") + "/mediation-processor-state";
    private String inputTopic;
    private String outputTopic;
    private String errorTopic = "pipeline-errors";
    private String inputSchemaFile;
    private String outputSchemaFile;
    private String eventTimeField;
    private long commitIntervalMs = 1000L;
    private List<StageSpec> stages = List.of();

    public void validate() {
        if (applicationId == null || applicationId.isBlank()) {
            throw new IllegalArgumentException("processor config requires 'applicationId'");
        }
        if (inputTopic == null || inputTopic.isBlank()) {
            throw new IllegalArgumentException("processor config requires 'inputTopic'");
        }
        if (outputTopic == null || outputTopic.isBlank()) {
            throw new IllegalArgumentException("processor config requires 'outputTopic'");
        }
        if (errorTopic == null || errorTopic.isBlank()) {
            throw new IllegalArgumentException("processor config requires 'errorTopic'");
        }
        if (stages == null || stages.isEmpty()) {
            throw new IllegalArgumentException("processor config requires at least one entry in 'stages'");
        }
    }

    public String effectiveBootstrapServers() {
        return Env.get("KAFKA_BOOTSTRAP", bootstrapServers);
    }

    public String effectiveStateDir() {
        return Env.get("STATE_DIR", stateDir);
    }

    public String getApplicationId() { return applicationId; }
    public void setApplicationId(String applicationId) { this.applicationId = applicationId; }

    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

    public String getStateDir() { return stateDir; }
    public void setStateDir(String stateDir) { this.stateDir = stateDir; }

    public String getInputTopic() { return inputTopic; }
    public void setInputTopic(String inputTopic) { this.inputTopic = inputTopic; }

    public String getOutputTopic() { return outputTopic; }
    public void setOutputTopic(String outputTopic) { this.outputTopic = outputTopic; }

    public String getErrorTopic() { return errorTopic; }
    public void setErrorTopic(String errorTopic) { this.errorTopic = errorTopic; }

    public String getInputSchemaFile() { return inputSchemaFile; }
    public void setInputSchemaFile(String inputSchemaFile) { this.inputSchemaFile = inputSchemaFile; }

    public String getOutputSchemaFile() { return outputSchemaFile; }
    public void setOutputSchemaFile(String outputSchemaFile) { this.outputSchemaFile = outputSchemaFile; }

    public String getEventTimeField() { return eventTimeField; }
    public void setEventTimeField(String eventTimeField) { this.eventTimeField = eventTimeField; }

    public long getCommitIntervalMs() { return commitIntervalMs; }
    public void setCommitIntervalMs(long commitIntervalMs) { this.commitIntervalMs = commitIntervalMs; }

    public List<StageSpec> getStages() { return stages; }
    public void setStages(List<StageSpec> stages) { this.stages = stages == null ? List.of() : stages; }
}
