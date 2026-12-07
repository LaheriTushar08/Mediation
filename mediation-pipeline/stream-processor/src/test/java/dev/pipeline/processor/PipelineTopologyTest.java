package dev.pipeline.processor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import dev.pipeline.common.JsonSerde;
import dev.pipeline.common.YamlLoader;
import dev.pipeline.common.schema.RecordSchema;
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

/**
 * Verifies the YAML-configured and schema-driven stream processor in memory with TopologyTestDriver.
 */
class PipelineTopologyTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, JsonNode> usage;
    private TestOutputTopic<String, JsonNode> summary;
    private TestOutputTopic<String, JsonNode> errors;

    @BeforeEach
    void setUp() throws Exception {
        Path configFile = resolveRepoPath("config/processor.yaml");
        PipelineBuilder builder = PipelineBuilder.fromConfigFile(configFile);
        PipelineConfig config = builder.config();
        config.setStateDir(Files.createTempDirectory("pipeline-test").toString());

        Properties props = ProcessorApp.streamsProperties(config);
        props.put(StreamsConfig.STATE_DIR_CONFIG, Path.of(config.getStateDir()).toString());
        driver = new TopologyTestDriver(builder.build(), props);

        usage = driver.createInputTopic(config.getInputTopic(), Serdes.String().serializer(), JsonSerde.instance().serializer());
        summary = driver.createOutputTopic(config.getOutputTopic(), Serdes.String().deserializer(), JsonSerde.instance().deserializer());
        errors = driver.createOutputTopic(config.getErrorTopic(), Serdes.String().deserializer(), JsonSerde.instance().deserializer());

        driver.createInputTopic("ref-offers", Serdes.String().serializer(), JsonSerde.instance().serializer())
                .pipeInput("o1", json("{\"offerId\":\"o1\",\"planName\":\"Basic\",\"ratePerMb\":0.5}"));
    }

    @AfterEach
    void tearDown() {
        if (driver != null) {
            driver.close();
        }
    }

    @Test
    void runsConfiguredYamlStagesAndProjectsOutputSchema() {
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
    void duplicateCompositeKeysRouteToErrorsAndAreCountedOnce() {
        String session = """
                {"sessionId":"s1","subscriberId":"sub1","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":1048576}]}""";
        usage.pipeInput("sub1", json(session));
        usage.pipeInput("sub1", json(session));

        List<KeyValue<String, JsonNode>> out = summary.readKeyValuesToList();
        assertEquals(1L, out.get(out.size() - 1).value.path("recordCount").asLong());

        List<KeyValue<String, JsonNode>> errs = errors.readKeyValuesToList();
        assertEquals(1, errs.size());
        assertEquals("dedupe-events", errs.get(0).value.path("stage").asText());
    }

    @Test
    void schemaRuleAndEnrichmentViolationsRouteToErrors() {
        usage.pipeInput("sub1", json("""
                {"sessionId":"s2","subscriberId":"sub1","offerId":"o1","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":-5}]}"""));
        usage.pipeInput("sub2", json("""
                {"sessionId":"s3","subscriberId":"sub2","offerId":"nope","timestamp":"2026-01-15T10:00:10Z",
                 "usages":[{"serviceId":"data","bytes":100}]}"""));

        List<KeyValue<String, JsonNode>> errs = errors.readKeyValuesToList();
        assertEquals(2, errs.size());
        assertEquals("validate-usage", errs.get(0).value.path("stage").asText());
        assertEquals("enrich-offer", errs.get(1).value.path("stage").asText());
        assertTrue(summary.isEmpty());
    }

    @Test
    void supportsArbitraryUserDefinedSchemaAndStageSubset() throws Exception {
        RecordSchema customIn = YamlLoader.loadString("""
                name: sensor-reading
                fields:
                  - name: deviceId
                    type: string
                  - name: celsius
                    type: double
                  - name: internalSecret
                    type: string
                """, RecordSchema.class);

        RecordSchema customOut = YamlLoader.loadString("""
                name: sensor-fahrenheit
                fields:
                  - name: deviceId
                    type: string
                  - name: fahrenheit
                    type: double
                """, RecordSchema.class);

        PipelineConfig customCfg = YamlLoader.loadString("""
                applicationId: sensor-app
                inputTopic: raw-sensors
                outputTopic: clean-sensors
                errorTopic: sensor-errors
                stages:
                  - type: validate
                    rules:
                      - field: celsius
                        min: -100
                        max: 200
                  - type: map
                    operations:
                      - op: multiply
                        operands: [celsius, "1.8"]
                        target: tempScaled
                        scale: 2
                      - op: add
                        operands: [tempScaled, "32"]
                        target: fahrenheit
                        scale: 2
                """, PipelineConfig.class);
        customCfg.setStateDir(Files.createTempDirectory("sensor-test").toString());

        try (TopologyTestDriver customDriver = new TopologyTestDriver(
                new PipelineBuilder(customCfg, customIn, customOut).build(),
                ProcessorApp.streamsProperties(customCfg))) {
            var in = customDriver.createInputTopic("raw-sensors", Serdes.String().serializer(), JsonSerde.instance().serializer());
            var out = customDriver.createOutputTopic("clean-sensors", Serdes.String().deserializer(), JsonSerde.instance().deserializer());

            in.pipeInput("dev-1", json("{\"deviceId\":\"dev-1\",\"celsius\":25.0,\"internalSecret\":\"drop-me\"}"));

            JsonNode result = out.readValue();
            assertEquals("dev-1", result.path("deviceId").asText());
            assertEquals(77.0, result.path("fahrenheit").asDouble(), 1e-6);
            assertNull(result.get("internalSecret"));
        }
    }

    private static Path resolveRepoPath(String relative) {
        Path direct = Path.of(relative);
        if (Files.exists(direct)) {
            return direct;
        }
        return Path.of("..").resolve(relative).normalize();
    }

    private static JsonNode json(String text) {
        try {
            return JsonSerde.MAPPER.readTree(text);
        } catch (Exception e) {
            throw new IllegalArgumentException(e);
        }
    }
}
