package com.dyrnq.cdc.sink.es;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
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
 *   <tr><td>a big integer that is not signed</td><td>{@code unsigned_long}</td></tr>
 *   <tr><td>a decimal</td><td>{@code scaled_float} (or {@code keyword}, see {@link EsDecimal})</td></tr>
 *   <tr><td>a float / a double</td><td>{@code float} / {@code double}</td></tr>
 *   <tr><td>a char / a varchar / an enum / a set</td><td>{@code keyword}</td></tr>
 *   <tr><td>a text</td><td>{@code text}</td></tr>
 *   <tr><td>a binary</td><td>{@code binary}</td></tr>
 *   <tr><td>a JSON document</td><td>{@code object}</td></tr>
 *   <tr><td>a date / a datetime</td><td>{@code date}</td></tr>
 *   <tr><td>a time</td><td>{@code long} (the milliseconds since the midnight)</td></tr>
 * </table>
 *
 * <p>The mapping is also the <b>contract of the values</b>: the type of a field says how many
 * digits of a value the cluster keeps (see {@link EsField}). The landing checks the values
 * against the mapping of the index, so that a value that the cluster would round is refused
 * instead of being written with a loss.
 */
public final class EsMapping {

    /**
     * The biggest scale whose scaling factor (10 to the power of the scale) is held exactly by
     * a floating point number: 10^22 is, 10^23 is not.
     */
    private static final int MAX_EXACT_SCALE = 22;

    private EsMapping() {}

    /**
     * The mapping of the index of a table.
     *
     * @param schema   the schema of the source, {@code null} when the message carries none
     * @param meta     whether the metadata of the change is stored in the document
     * @param decimals how a decimal of the source is carried
     * @return the body of the request that creates the index
     */
    public static String of(TableSchemaInfo schema, boolean meta, EsDecimal decimals) {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        ObjectNode mappings = root.putObject("mappings");
        ObjectNode properties = mappings.putObject("properties");
        if (schema != null) {
            for (ColumnSchema column : schema.columns()) {
                if (column.name() == null || column.name().isBlank()) {
                    continue;
                }
                properties.set(column.name(), property(fieldOf(column, decimals)));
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
     * The fields of the index of a table: how each column is carried.
     *
     * @param schema   the schema of the source, {@code null} when the message carries none
     * @param decimals how a decimal of the source is carried
     * @return the fields, by the name of the column
     */
    public static Map<String, EsField> fields(TableSchemaInfo schema, EsDecimal decimals) {
        Map<String, EsField> fields = new LinkedHashMap<>();
        if (schema == null) {
            return fields;
        }
        for (ColumnSchema column : schema.columns()) {
            if (column.name() == null || column.name().isBlank()) {
                continue;
            }
            fields.put(column.name(), fieldOf(column, decimals));
        }
        return fields;
    }

    /**
     * The fields of an index that exists already, read from its mapping.
     *
     * <p>The mapping of an index that exists is not modified, so it is the truth: the values are
     * checked against it.
     *
     * @param mapping the mapping of the index, as the cluster answers it
     * @return the fields, by the name of the column
     */
    public static Map<String, EsField> fieldsOf(JsonNode mapping) {
        Map<String, EsField> fields = new LinkedHashMap<>();
        if (mapping == null) {
            return fields;
        }
        JsonNode properties = properties(mapping);
        if (!properties.isObject()) {
            return fields;
        }
        properties.fields().forEachRemaining(entry -> {
            JsonNode property = entry.getValue();
            String type = property.path("type").asText("");
            BigDecimal factor = null;
            if (property.has("scaling_factor")) {
                try {
                    factor = new BigDecimal(property.path("scaling_factor").asText());
                } catch (NumberFormatException e) {
                    factor = null;
                }
            }
            fields.put(entry.getKey(), new EsField(type, factor));
        });
        return fields;
    }

    /**
     * The properties of a mapping.
     *
     * <p>The cluster nests the mapping under the name of the index ({@code {"the.index":{"mappings":
     * {"properties":{...}}}}}), so the name is looked up when the mapping is not at the root.
     *
     * @param mapping the mapping, as the cluster answers it
     * @return the properties of the mapping
     */
    private static JsonNode properties(JsonNode mapping) {
        JsonNode properties = mapping.path("mappings").path("properties");
        if (properties.isObject()) {
            return properties;
        }
        for (JsonNode index : mapping) {
            JsonNode found = index.path("mappings").path("properties");
            if (found.isObject()) {
                return found;
            }
        }
        return properties;
    }

    /**
     * The columns of the source that the mapping of an index does not have.
     *
     * <p>The columns that the index has are not returned: the type of a field belongs to the index,
     * and the cluster refuses to change it.
     *
     * @param schema the schema of the source, {@code null} when the message carries none
     * @param known  the names of the columns that the index has
     * @return the columns that are missing
     */
    public static List<ColumnSchema> missing(TableSchemaInfo schema, Collection<String> known) {
        if (schema == null) {
            return List.of();
        }
        List<ColumnSchema> missing = new ArrayList<>();
        for (ColumnSchema column : schema.columns()) {
            if (column.name() == null || column.name().isBlank() || known.contains(column.name())) {
                continue;
            }
            missing.add(column);
        }
        return missing;
    }

    /**
     * The body of a request that adds the columns to the mapping of an index.
     *
     * <p>The types are the ones that the creation of the index uses: the cluster maps a column
     * that it does not know to a floating point number when it is a decimal, and the digits of the
     * value are lost.
     *
     * @param columns  the columns
     * @param decimals how a decimal of the source is carried
     * @return the body of the request
     */
    public static String update(List<ColumnSchema> columns, EsDecimal decimals) {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        ObjectNode properties = root.putObject("properties");
        for (ColumnSchema column : columns) {
            properties.set(column.name(), property(fieldOf(column, decimals)));
        }
        return root.toString();
    }

    /**
     * How a column of the source is carried by the index.
     *
     * @param column   the column
     * @param decimals how a decimal of the source is carried
     * @return the field of the column
     */
    public static EsField fieldOf(ColumnSchema column, EsDecimal decimals) {
        switch (column.type()) {
            case ColumnSchema.TINYINT:
            case ColumnSchema.SMALLINT:
            case ColumnSchema.INT:
                // the unsigned integers of that size fit in a signed 64 bit integer
                return EsField.of("long");
            case ColumnSchema.BIGINT:
                // the biggest unsigned 64 bit integer does not fit in a signed one
                return column.unsigned() ? EsField.of("unsigned_long") : EsField.of("long");
            case ColumnSchema.DECIMAL:
                return decimalField(column, decimals);
            case ColumnSchema.DOUBLE:
                return EsField.of("double");
            case ColumnSchema.FLOAT:
                return EsField.of("float");
            case ColumnSchema.YEAR:
            case ColumnSchema.TIME:
                return EsField.of("long");
            case ColumnSchema.CHAR:
            case ColumnSchema.VARCHAR:
            case ColumnSchema.ENUM:
            case ColumnSchema.SET:
                return EsField.of("keyword");
            case ColumnSchema.TEXT:
                return EsField.of("text");
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                return EsField.of("binary");
            case ColumnSchema.JSON:
                return EsField.of("object");
            case ColumnSchema.DATE:
            case ColumnSchema.DATETIME:
                return EsField.of("date");
            default:
                return EsField.of("keyword");
        }
    }

    /**
     * How a column is carried by a field that the mapping of the index does not have.
     *
     * <p>The cluster maps such a field by itself, and it maps a decimal to a floating point
     * number: the value is checked against that, not against the type the landing would have
     * chosen.
     *
     * @param column the column
     * @return the field of the column
     */
    public static EsField dynamicField(ColumnSchema column) {
        if (ColumnSchema.DECIMAL.equals(column.type())) {
            // the cluster maps a decimal of its own accord to a floating point number
            return EsField.of("double");
        }
        return fieldOf(column, EsDecimal.SCALED_FLOAT);
    }

    /**
     * How a decimal of the source is carried by the index.
     *
     * @param column   the column
     * @param decimals how a decimal of the source is carried
     * @return the field of the column
     */
    private static EsField decimalField(ColumnSchema column, EsDecimal decimals) {
        if (decimals == EsDecimal.STRING) {
            // the text of the digits: not a digit is lost
            return EsField.text();
        }
        int scale = column.scale();
        if (column.precision() <= 0) {
            // the scale of the column is not declared: a floating point number is the best that
            // can be done, and the values that it cannot carry are refused
            return EsField.of("double");
        }
        if (scale <= 0) {
            // a decimal without a fraction is an integer
            return EsField.of("long");
        }
        if (scale > MAX_EXACT_SCALE) {
            // the scaling factor of that scale is not held exactly by a floating point number
            return EsField.of("double");
        }
        return EsField.scaledFloat(BigDecimal.TEN.pow(scale));
    }

    /**
     * The definition of a property of the mapping.
     *
     * @param field the field
     * @return the definition
     */
    private static ObjectNode property(EsField field) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("type", field.type());
        if (field.scalingFactor() != null) {
            node.put("scaling_factor", field.scalingFactor().doubleValue());
        }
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
