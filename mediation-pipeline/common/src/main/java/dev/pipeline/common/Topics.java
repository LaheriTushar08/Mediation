package dev.pipeline.common;

/** Topic names shared by all modules. Each can be overridden with an environment variable. */
public final class Topics {

    /** Raw usage records published by the file source. */
    public static final String RAW_USAGE = Env.get("TOPIC_RAW_USAGE", "raw-usage");
    /** Compacted reference data (offer id -> plan name + rate). */
    public static final String REF_OFFERS = Env.get("TOPIC_REF_OFFERS", "ref-offers");
    /** Final output of the stream processor, consumed by the file sink. */
    public static final String USAGE_SUMMARY = Env.get("TOPIC_USAGE_SUMMARY", "usage-summary");
    /** Dead-letter topic for records rejected by any processing stage. */
    public static final String PIPELINE_ERRORS = Env.get("TOPIC_PIPELINE_ERRORS", "pipeline-errors");
    /** Lines the file source could not parse. */
    public static final String PARSE_ERRORS = Env.get("TOPIC_PARSE_ERRORS", "parse-errors");

    private Topics() {
    }
}
