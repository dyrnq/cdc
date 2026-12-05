package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;
import com.dyrnq.cdc.sink.jdbc.ValueConversionException;
import com.dyrnq.cdc.sink.jdbc.WriteColumn;
import com.dyrnq.cdc.sink.jdbc.WritePlanner;
import com.dyrnq.cdc.spi.sink.SinkRecord;

/**
 * Tests of the rendering of the rows in the text format of {@code COPY}.
 */
class CopyWriterTest {

    private static final TableSchemaInfo SCHEMA = new TableSchemaInfo(
            List.of(
                    new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                    new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false),
                    new ColumnSchema("payload", ColumnSchema.JSON, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("data", ColumnSchema.BLOB, 0, 0, 0, 0, true, false, false),
                    new ColumnSchema("created_at", ColumnSchema.DATETIME, 0, 0, 0, 3, true, false, false)),
            List.of("id"));

    private static SinkRecord record(Map<String, Object> row) {
        return new SinkRecord(
                "flink.demo.t_order", "1", OpType.INSERT, "demo", "t_order", "", 1700000000000L, row, SCHEMA);
    }

    private static WriteColumn column(String name, String type) {
        ColumnSchema source = SCHEMA.columns().stream()
                .filter(c -> c.name().equals(name))
                .findFirst()
                .orElse(null);
        return new WriteColumn(name, source, source, false);
    }

    private static String value(WriteColumn column, Object value) {
        StringBuilder sb = new StringBuilder();
        CopyWriter.appendValue(sb, column.source, column.target, value);
        return sb.toString();
    }

    @Test
    @DisplayName("a text is written as it is")
    void aTextIsWrittenAsItIs() {
        assertEquals("hello", value(column("name", ColumnSchema.VARCHAR), "hello"));
    }

    @Test
    @DisplayName("a null value is written as the marker of PostgreSQL")
    void aNullValue() {
        assertEquals("\\N", value(column("name", ColumnSchema.VARCHAR), null));
    }

    @Test
    @DisplayName("the special characters are escaped")
    void theSpecialCharactersAreEscaped() {
        assertEquals("a\\tb", value(column("name", ColumnSchema.VARCHAR), "a\tb"));
        assertEquals("a\\nb", value(column("name", ColumnSchema.VARCHAR), "a\nb"));
        assertEquals("a\\rb", value(column("name", ColumnSchema.VARCHAR), "a\rb"));
        assertEquals("a\\\\b", value(column("name", ColumnSchema.VARCHAR), "a\\b"));
    }

    @Test
    @DisplayName("a binary value is written in the hexadecimal format")
    void aBinaryValue() {
        String base64 = Base64.getEncoder().encodeToString(new byte[] {0x01, 0x02, (byte) 0xFF});
        assertEquals("\\x0102ff", value(column("data", ColumnSchema.BLOB), base64));
    }

    @Test
    @DisplayName("a JSON document is written as its text")
    void aJsonDocument() {
        String base64 = Base64.getEncoder().encodeToString("{\"a\":1}".getBytes(StandardCharsets.UTF_8));
        assertEquals("{\"a\":1}", value(column("payload", ColumnSchema.JSON), base64));
    }

    @Test
    @DisplayName("the marker of the wall clock is removed")
    void theMarkerOfTheWallClock() {
        assertEquals(
                "2024-01-15T10:20:30.123",
                value(column("created_at", ColumnSchema.DATETIME), "2024-01-15T10:20:30.123Z"));
    }

    @Test
    @DisplayName("a binary value that is not base64 is refused")
    void aBinaryValueThatIsNotBase64() {
        // The value of a binary column of the source is a base64 string: a value that is not
        // base64 cannot be written, and it will never land.
        WriteColumn column = column("data", ColumnSchema.BLOB);
        ValueConversionException failure = assertThrows(
                ValueConversionException.class,
                () -> CopyWriter.appendValue(new StringBuilder(), column.source, column.target, "not base64"));
        assertTrue(
                failure.getMessage().contains("data"),
                "the failure does not carry the column: " + failure.getMessage());
    }

    @Test
    @DisplayName("the rows are separated by a new line and the values by a tabulation")
    void theRows() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        row.put("name", "first");
        StringBuilder sb = new StringBuilder();
        CopyWriter.appendRow(
                sb, List.of(column("id", ColumnSchema.BIGINT), column("name", ColumnSchema.VARCHAR)), record(row));
        assertEquals("1\tfirst\n", sb.toString());
    }

    @Test
    @DisplayName("the technical key column holds the key of the message")
    void theTechnicalKeyColumn() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1L);
        ColumnSchema technical = WritePlanner.technicalColumn();
        StringBuilder sb = new StringBuilder();
        CopyWriter.appendRow(sb, List.of(new WriteColumn("__cdc_key", technical, technical, true)), record(row));
        assertEquals("1\n", sb.toString());
    }
}
