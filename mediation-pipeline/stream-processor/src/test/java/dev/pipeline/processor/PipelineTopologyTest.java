package dev.pipeline.processor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.processor.core.PipelineBuilder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs the whole stage chain in-memory with TopologyTestDriver - no Kafka broker or Docker needed. */
class PipelineTopologyTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, JsonNode> usage;
    private TestOutputTopic<String, JsonNode> summary;
    private TestOutputTopic<String, JsonNode> errors;

    @BeforeEach
    void setUp() throws Exception {
        PipelineConfig config = new PipelineConfig()
                .stateDir(Files.createTempDirectory("pipeline-test").toString())
                .aggregateWindowSec(60);
        Properties props = ProcessorApp.streamsProperties(config);
        props.put(StreamsConfig.STATE_DIR_CONFIG, Path.of(config.stateDir()).toString());
        driver = new TopologyTestDriver(new PipelineBuilder(config).build(), props);

        usage = driver.createInputTopic(config.inputTopic(), Serdes.String().serializer(), JsonSerde.instance().serializer());
        summary = driver.createOutputTopic(config.outputTopic(), Serdes.String().deserializer(), JsonSerde.instance().deserializer());
        errors = driver.createOutputTopic(config.errorTopic(), Serdes.String().deserializer(), JsonSerde.instance().deserializer());

        driver.createInputTopic(config.refOffersTopic(), Serdes.String().serializer(), JsonSerde.instance().serializer())
                .pipeInput("o1", json("{\"offerId\":\"o1\",\"planName\":\"Basic\",\"ratePerMb\":0.5}"));
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void splitsEnrichesChargesAndAggregatesPerSubscriber() {
        usage.pipeInput("sub1", json("""
                {"sessionId":"s1","subscriberId":"sub1","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":2097152},{"serviceId":"video","bytes":1048576}]}"""));

        List<KeyValue<String, JsonNode>> out = summary.readKeyValuesToList();
        JsonNode last = out.get(out.size() - 1).value;
        assertEquals("sub1", last.path("subscriberId").asText());
        assertEquals(3145728L, last.path("totalBytes").asLong());
        assertEquals(1.5, last.path("totalCharge").asDouble(), 1e-9);
        assertEquals(2L, last.path("recordCount").asLong());
        assertEquals("2026-01-15T10:00:00Z", last.path("windowStart").asText());
        assertTrue(errors.isEmpty());
    }

    @Test
    void duplicateSessionIsSentToErrorTopicAndNotCountedTwice() {
        String session = """
                {"sessionId":"s1","subscriberId":"sub1","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":1048576}]}""";
        usage.pipeInput("sub1", json(session));
        usage.pipeInput("sub1", json(session));

        List<KeyValue<String, JsonNode>> out = summary.readKeyValuesToList();
        assertEquals(1L, out.get(out.size() - 1).value.path("recordCount").asLong());

        List<KeyValue<String, JsonNode>> errs = errors.readKeyValuesToList();
        assertEquals(1, errs.size());
        assertEquals("dedupe", errs.get(0).value.path("stage").asText());
    }

    @Test
    void invalidAndUnknownOfferRecordsGoToErrorTopic() {
        usage.pipeInput("sub1", json("""
                {"sessionId":"s2","subscriberId":"sub1","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":-5}]}"""));
        usage.pipeInput("sub2", json("""
                {"sessionId":"s3","subscriberId":"sub2","offerId":"nope","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":100}]}"""));

        List<KeyValue<String, JsonNode>> errs = errors.readKeyValuesToList();
        assertEquals(2, errs.size());
        assertEquals("validate", errs.get(0).value.path("stage").asText());
        assertEquals("enrich", errs.get(1).value.path("stage").asText());
        assertTrue(summary.isEmpty());
    }

    private static JsonNode json(String text) {
        try {
            return JsonSerde.MAPPER.readTree(text);
        } catch (Exception e) {
            throw new IllegalArgumentException(e);
        }
    }
}
