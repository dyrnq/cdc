package com.dyrnq.cdc.sink.postgresql;

import java.io.IOException;
import java.io.Reader;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyManager;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.json.JsonDocuments;
import com.dyrnq.cdc.sink.jdbc.ValueBinder;
import com.dyrnq.cdc.sink.jdbc.ValueConversionException;
import com.dyrnq.cdc.sink.jdbc.WriteColumn;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * The fast path of the PostgreSQL landing: the rows are read with {@code COPY}.
 *
 * <p>{@code COPY} is by far the fastest way to write a lot of rows into PostgreSQL, but it cannot
 * do an upsert: it only inserts. The rows are therefore copied into a temporary table and moved to
 * the destination with an {@code INSERT ... SELECT ... ON CONFLICT ... DO UPDATE}:
 *
 * <pre>{@code
 * CREATE TEMP TABLE cdc_staging_1 (LIKE "landing"."t_order") ON COMMIT DROP;
 * COPY cdc_staging_1 ("id", "name") FROM STDIN WITH (FORMAT text);
 * INSERT INTO "landing"."t_order" ("id", "name")
 *     SELECT "id", "name" FROM cdc_staging_1
 *     ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name";
 * }</pre>
 *
 * <p>The text format of {@code COPY} is used: the values are separated by a tabulation, the rows
 * by a new line, a null value is {@code \N} and the backslash, the tabulation and the new line
 * are escaped.
 */
public final class CopyWriter {

    /**
     * The marker of a null value in the text format of {@code COPY}.
     */
    private static final String NULL = "\\N";

    private CopyWriter() {}

    /**
     * Renders one row in the text format of {@code COPY}.
     *
     * @param sb     the buffer
     * @param columns the columns that are written
     * @param record the change
     * @throws ValueConversionException when a value of the row does not fit the type of the column
     */
    public static void appendRow(StringBuilder sb, List<WriteColumn> columns, SinkRecord record) {
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                sb.append('\t');
            }
            WriteColumn column = columns.get(i);
            Object value = column.technicalKey ? record.key() : record.row().get(column.valueKey());
            appendValue(sb, column.source, column.target, value);
        }
        sb.append('\n');
    }

    /**
     * Renders one value in the text format of {@code COPY}.
     *
     * <p>The <b>target</b> decides how the value is written (a binary value is a hexadecimal
     * string, a JSON document is its text), the <b>source</b> decides how the value is read (a
     * binary value of the source is a base64 string).
     *
     * <p>A value that cannot be converted (a binary value that is not base64) is refused with a
     * {@link ValueConversionException}: it will never land, and the landing has to say so.
     *
     * @param sb     the buffer
     * @param source the schema of the column of the source
     * @param target the schema of the column of the destination
     * @param value  the value
     * @throws ValueConversionException when the value does not fit the type of the column
     */
    public static void appendValue(StringBuilder sb, ColumnSchema source, ColumnSchema target, Object value) {
        if (value == null) {
            sb.append(NULL);
            return;
        }
        // the technical key column has no schema of its own: it holds a text
        String family = target != null ? target.type() : (source != null ? source.type() : ColumnSchema.VARCHAR);
        String column = target != null ? target.name() : (source != null ? source.name() : null);
        try {
            switch (family) {
                case ColumnSchema.BOOLEAN:
                    // a boolean is written as a boolean: the value of the source is a number
                    // (a TINYINT(1)) or a bit (a BIT(1))
                    sb.append(ValueBinder.toBoolean(source, value) ? "true" : "false");
                    return;
                case ColumnSchema.BLOB:
                case ColumnSchema.BIT:
                case ColumnSchema.GEOMETRY:
                    // a bytea is written in the hexadecimal format
                    sb.append("\\x").append(hex(ValueBinder.toBytes(source, value)));
                    return;
                case ColumnSchema.JSON:
                    // the capture publishes the binary JSON of MySQL: the text of the document
                    // is what the column of the destination takes
                    sb.append(escape(JsonDocuments.text(ValueBinder.toBytes(source, value))));
                    return;
                case ColumnSchema.DATETIME:
                case ColumnSchema.TIME:
                    // the capture marks the wall clock of a time with a Z
                    sb.append(escape(stamp(ValueBinder.toText(value))));
                    return;
                default:
                    sb.append(escape(ValueBinder.toText(value)));
            }
        } catch (IllegalArgumentException e) {
            // the value does not fit the column of the destination: the change cannot be landed
            throw new ValueConversionException(column, source == null ? null : source.type(), family, value, e);
        }
    }

    /**
     * Copies the rows into a table.
     *
     * <p>The rows are read from a {@link Reader}, so that they are not all in the memory at once:
     * the driver reads them a piece at a time.
     *
     * @param connection the connection to the destination
     * @param table      the table the rows are copied into
     * @param columns    the columns that are written
     * @param rows       the rows, in the text format of {@code COPY}
     * @return the number of the rows that were copied
     * @throws SQLException when the rows cannot be copied
     */
    public static long copy(Connection connection, String table, List<String> columns, Reader rows)
            throws SQLException {
        PGConnection pg = connection.unwrap(PGConnection.class);
        CopyManager manager = pg.getCopyAPI();
        StringBuilder sql = new StringBuilder("COPY ").append(table).append(" (");
        boolean first = true;
        for (String column : columns) {
            if (!first) {
                sql.append(", ");
            }
            first = false;
            sql.append(column);
        }
        sql.append(") FROM STDIN WITH (FORMAT text)");
        try {
            return manager.copyIn(sql.toString(), rows);
        } catch (IOException e) {
            throw new SQLException("The rows cannot be copied into " + table, e);
        }
    }

    /**
     * The value of a temporal column, without the marker of the wall clock.
     *
     * @param value the value
     * @return the value
     */
    private static String stamp(String value) {
        String text = value.trim();
        return text.endsWith("Z") ? text.substring(0, text.length() - 1) : text;
    }

    /**
     * Escapes the characters that have a meaning in the text format of {@code COPY}.
     *
     * @param value the value
     * @return the escaped value
     */
    public static String escape(String value) {
        if (value == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
        return sb.toString();
    }

    /**
     * The hexadecimal representation of bytes.
     *
     * @param bytes the bytes
     * @return the hexadecimal text
     */
    public static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
