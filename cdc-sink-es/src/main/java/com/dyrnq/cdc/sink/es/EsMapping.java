package com.dyrnq.cdc.sink.es;

import java.util.List;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * The mapping of an index, derived from the schema of the source.
 *
 * <p>The capture publishes the schema of the table in the header {@code cdc.schema} of every
 * message, so the sink knows the type of every column without asking the destination. The
 * mapping is written when the index is created; an index that exists already keeps the mapping
 * it has (like the connector of Debezium does).
 *
 * <p>The types of MySQL become the types of Elasticsearch:
 *
 * <table border="1">
 *   <caption>The mapping</caption>
 *   <tr><th>The source</th><th>The destination</th></tr>
 *   <tr><td>an integer</td><td>{@code long}</td></tr>
 *   <tr><td>a decimal</td><td>{@code double}</td></tr>
 *   <tr><td>a float / a double</td><td>{@code float} / {@code double}</td></tr>
 *   <tr><td>a char / a varchar / an enum / a set</td><td>{@code keyword}</td></tr>
 *   <tr><td>a text</td><td>{@code text}</td></tr>
 *   <tr><td>a binary</td><td>{@code binary}</td></tr>
 *   <tr><td>a JSON document</td><td>{@code object}</td></tr>
 *   <tr><td>a date / a datetime</td><td>{@code date}</td></tr>
 *   <tr><td>a time</td><td>{@code long} (the milliseconds since the midnight)</td></tr>
 * </table>
 */
public final class EsMapping {

    private EsMapping() {}

    /**
     * The mapping of the index of a table.
     *
     * @param schema the schema of the source, {@code null} when the message carries none
     * @param meta   whether the metadata of the change is stored in the document
     * @return the body of the request that creates the index
     */
    public static String of(TableSchemaInfo schema, boolean meta) {
        ObjectNode root = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
        ObjectNode mappings = root.putObject("mappings");
        ObjectNode properties = mappings.putObject("properties");
        if (schema != null) {
            for (ColumnSchema column : schema.columns()) {
                if (column.name() == null || column.name().isBlank()) {
                    continue;
                }
                properties.set(column.name(), property(typeOf(column)));
            }
        }
        if (meta) {
            // the metadata is stored, but it is not indexed: it is not searched
            ObjectNode metadata = properties.putObject(EsSinkOptions.META_FIELD);
            metadata.put("type", "object");
            metadata.put("enabled", false);
        }
        return root.toString();
    }

    /**
     * The type of a column of the source.
     *
     * @param column the column
     * @return the name of the type of Elasticsearch
     */
    public static String typeOf(ColumnSchema column) {
        switch (column.type()) {
            case ColumnSchema.TINYINT:
            case ColumnSchema.SMALLINT:
            case ColumnSchema.INT:
            case ColumnSchema.BIGINT:
            case ColumnSchema.YEAR:
            case ColumnSchema.TIME:
                return "long";
            case ColumnSchema.DECIMAL:
            case ColumnSchema.DOUBLE:
                return "double";
            case ColumnSchema.FLOAT:
                return "float";
            case ColumnSchema.CHAR:
            case ColumnSchema.VARCHAR:
            case ColumnSchema.ENUM:
            case ColumnSchema.SET:
                return "keyword";
            case ColumnSchema.TEXT:
                return "text";
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                return "binary";
            case ColumnSchema.JSON:
                return "object";
            case ColumnSchema.DATE:
            case ColumnSchema.DATETIME:
                return "date";
            default:
                return "keyword";
        }
    }

    /**
     * The definition of a property of the mapping.
     *
     * @param type the type of Elasticsearch
     * @return the definition
     */
    private static ObjectNode property(String type) {
        ObjectNode node = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
        node.put("type", type);
        return node;
    }

    /**
     * The names of the columns of a schema.
     *
     * @param schema the schema
     * @return the names
     */
    public static List<String> columns(TableSchemaInfo schema) {
        if (schema == null) {
            return List.of();
        }
        return schema.columns().stream().map(ColumnSchema::name).toList();
    }
}
