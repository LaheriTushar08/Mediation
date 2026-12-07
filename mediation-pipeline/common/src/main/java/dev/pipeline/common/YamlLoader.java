package dev.pipeline.common;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Loads service configuration and schema files written in YAML or JSON, and resolves CLI / env config paths.
 */
public final class YamlLoader {

    public static final ObjectMapper YAML_MAPPER = YAMLMapper.builder(new YAMLFactory())
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public static final ObjectMapper JSON_MAPPER = JsonMapper.builder()
            .enable(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private YamlLoader() {
    }

    public static <T> T load(Path file, Class<T> type) throws IOException {
        if (!Files.exists(file)) {
            throw new IllegalArgumentException("Configuration/schema file not found: " + file.toAbsolutePath());
        }
        String name = file.getFileName().toString().toLowerCase();
        ObjectMapper mapper = name.endsWith(".json") ? JSON_MAPPER : YAML_MAPPER;
        return mapper.readValue(file.toFile(), type);
    }

    public static <T> T loadString(String yamlContent, Class<T> type) throws IOException {
        return YAML_MAPPER.readValue(yamlContent, type);
    }

    /**
     * Resolves the config path from:
     * 1) {@code --config <path>} or {@code -c <path>} CLI argument
     * 2) {@code CONFIG_FILE} environment variable
     * 3) {@code defaultPath}
     */
    public static Path resolveConfigPath(String[] args, String defaultPath) {
        if (args != null) {
            for (int i = 0; i < args.length; i++) {
                if (("--config".equals(args[i]) || "-c".equals(args[i])) && i + 1 < args.length) {
                    return Path.of(args[i + 1]);
                }
                if (args[i].startsWith("--config=")) {
                    return Path.of(args[i].substring("--config=".length()));
                }
            }
        }
        return Path.of(Env.get("CONFIG_FILE", defaultPath));
    }

    public static boolean hasFlag(String[] args, String flag) {
        if (args == null) {
            return false;
        }
        for (String arg : args) {
            if (flag.equalsIgnoreCase(arg)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves a referenced path (such as {@code schemaFile}) against the working directory first,
     * then relative to the directory containing {@code configFile} (and its parent).
     */
    public static Path resolveRelative(Path configFile, String targetPath) {
        Path direct = Path.of(targetPath);
        if (Files.exists(direct) || configFile == null) {
            return direct;
        }
        Path parent = configFile.toAbsolutePath().getParent();
        if (parent != null) {
            Path sibling = parent.resolve(targetPath).normalize();
            if (Files.exists(sibling)) {
                return sibling;
            }
            if (parent.getParent() != null) {
                Path parentSibling = parent.getParent().resolve(targetPath).normalize();
                if (Files.exists(parentSibling)) {
                    return parentSibling;
                }
            }
        }
        return direct;
    }
}
