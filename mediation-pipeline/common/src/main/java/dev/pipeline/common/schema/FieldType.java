package dev.pipeline.common.schema;

/** Supported data types in user-supplied YAML/JSON record schemas. */
public enum FieldType {
    STRING,
    LONG,
    DOUBLE,
    BOOLEAN,
    TIMESTAMP,
    OBJECT,
    ARRAY
}
