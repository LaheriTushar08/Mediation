package dev.pipeline.processor;

import dev.pipeline.common.Env;
import dev.pipeline.common.Topics;
import java.util.Arrays;
import java.util.List;

/** All runtime settings of the stream processor. Defaults are suitable for the local demo. */
public class PipelineConfig {

    public static final String DEFAULT_STAGES = "validate,split,dedupe,enrich,map,aggregate";

    private String applicationId = "usage-pipeline";
    private String bootstrapServers = "localhost:9092";
    private String stateDir = System.getProperty("java.io.tmpdir") + "/usage-pipeline-state";
    private List<String> stages = parseStages(DEFAULT_STAGES);
    private String inputTopic = Topics.RAW_USAGE;
    private String refOffersTopic = Topics.REF_OFFERS;
    private String outputTopic = Topics.USAGE_SUMMARY;
    private String errorTopic = Topics.PIPELINE_ERRORS;

    /** How long an event id is remembered for duplicate detection. */
    private long dedupeWindowMs = 10 * 60 * 1000L;
    /** Tumbling window size of the aggregate stage. */
    private long aggregateWindowSec = 60;
    /** How long late records are still accepted into a window. */
    private long aggregateGraceSec = 10;
    /** "update" = emit on every change, "final" = emit once when the window closes. */
    private String aggregateEmit = "update";

    public static PipelineConfig fromEnv() {
        PipelineConfig c = new PipelineConfig();
        c.applicationId = Env.get("APPLICATION_ID", c.applicationId);
        c.bootstrapServers = Env.get("KAFKA_BOOTSTRAP", c.bootstrapServers);
        c.stateDir = Env.get("STATE_DIR", c.stateDir);
        c.stages = parseStages(Env.get("PIPELINE_STAGES", DEFAULT_STAGES));
        c.dedupeWindowMs = Env.getLong("DEDUPE_WINDOW_MS", c.dedupeWindowMs);
        c.aggregateWindowSec = Env.getLong("AGGREGATE_WINDOW_SEC", c.aggregateWindowSec);
        c.aggregateGraceSec = Env.getLong("AGGREGATE_GRACE_SEC", c.aggregateGraceSec);
        c.aggregateEmit = Env.get("AGGREGATE_EMIT", c.aggregateEmit);
        return c;
    }

    private static List<String> parseStages(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }

    public String applicationId() { return applicationId; }
    public String bootstrapServers() { return bootstrapServers; }
    public String stateDir() { return stateDir; }
    public List<String> stages() { return stages; }
    public String inputTopic() { return inputTopic; }
    public String refOffersTopic() { return refOffersTopic; }
    public String outputTopic() { return outputTopic; }
    public String errorTopic() { return errorTopic; }
    public long dedupeWindowMs() { return dedupeWindowMs; }
    public long aggregateWindowSec() { return aggregateWindowSec; }
    public long aggregateGraceSec() { return aggregateGraceSec; }
    public String aggregateEmit() { return aggregateEmit; }

    public PipelineConfig applicationId(String v) { this.applicationId = v; return this; }
    public PipelineConfig stateDir(String v) { this.stateDir = v; return this; }
    public PipelineConfig stages(String csv) { this.stages = parseStages(csv); return this; }
    public PipelineConfig aggregateEmit(String v) { this.aggregateEmit = v; return this; }
    public PipelineConfig aggregateWindowSec(long v) { this.aggregateWindowSec = v; return this; }
    public PipelineConfig dedupeWindowMs(long v) { this.dedupeWindowMs = v; return this; }
}
