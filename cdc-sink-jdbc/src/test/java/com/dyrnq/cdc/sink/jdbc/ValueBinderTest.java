package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Base64;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Tests of the binding of the values of a row to the parameters of a statement.
 *
 * <p>The capture renders the values as text (a date is {@code "2024-01-15"}, a binary value is a
 * base64 string), the destination expects the Java types of its driver.
 */
class ValueBinderTest {

    private final RecordingStatement recorder = new RecordingStatement();

    private final PreparedStatement statement = recorder.statement();

    private static ColumnSchema column(String type) {
        return new ColumnSchema("c", type, 0, 0, 0, 0, true, false, false);
    }

    private static byte[] hex(String text) {
        byte[] out = new byte[text.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(text.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    @Test
    @DisplayName("a date is bound as a date")
    void aDate() throws Exception {
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.DATE), null, "2024-01-15");
        assertEquals(LocalDate.of(2024, 1, 15), recorder.value(1));
    }

    @Test
    @DisplayName("a date and a time is bound as a date and a time")
    void aDateTime() throws Exception {
        new ValueBinder(new MysqlDialect())
                .bind(statement, 1, column(ColumnSchema.DATETIME), null, "2024-01-15T10:20:30.123Z");
        assertEquals(LocalDateTime.of(2024, 1, 15, 10, 20, 30, 123_000_000), recorder.value(1));
    }

    @Test
    @DisplayName("a date and a time without the marker is bound as well")
    void aDateTimeWithoutTheMarker() throws Exception {
        new ValueBinder(new MysqlDialect())
                .bind(statement, 1, column(ColumnSchema.DATETIME), null, "2024-01-15T10:20:30");
        assertEquals(LocalDateTime.of(2024, 1, 15, 10, 20, 30), recorder.value(1));
    }

    @Test
    @DisplayName("a time is bound as a time")
    void aTime() throws Exception {
        new ValueBinder(new PostgresDialect()).bind(statement, 1, column(ColumnSchema.TIME), null, "10:20:30.00000Z");
        assertEquals(LocalTime.of(10, 20, 30), recorder.value(1));
    }

    @Test
    @DisplayName("MySQL understands a time that is longer than a day")
    void aLongTimeInMySql() throws Exception {
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.TIME), null, "25:00:00.00000Z");
        assertEquals("25:00:00.00000", recorder.value(1));
    }

    @Test
    @DisplayName("a time that is not a time of the day is refused")
    void aTimeThatIsNotATimeOfTheDay() {
        // PostgreSQL holds a time of the day: a negative time and a time that is longer than a
        // day (MySQL allows both) do not fit into it. The value will never land, so the failure
        // is a permanent one.
        ValueBinder binder = new ValueBinder(new PostgresDialect());
        for (String value : new String[] {"838:59:59", "-100:00:00", "25:00:00"}) {
            ValueConversionException failure = assertThrows(
                    ValueConversionException.class,
                    () -> binder.bind(statement, 1, column(ColumnSchema.TIME), null, value));
            assertTrue(
                    failure.getMessage().contains(value),
                    "the failure does not carry the value: " + failure.getMessage());
        }
    }

    @Test
    @DisplayName("a binary value is decoded")
    void aBinaryValue() throws Exception {
        byte[] bytes = "hello".getBytes(StandardCharsets.UTF_8);
        String base64 = Base64.getEncoder().encodeToString(bytes);
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.BLOB), null, base64);
        assertArrayEquals(bytes, (byte[]) recorder.value(1));
    }

    @Test
    @DisplayName("a JSON document is decoded")
    void aJsonDocument() throws Exception {
        String json = "{\"a\":1}";
        String base64 = Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.JSON), null, base64);
        assertEquals(json, recorder.value(1));
    }

    @Test
    @DisplayName("a JSON document of the binary JSON of MySQL is bound as its text")
    void aJsonDocumentOfMySql() throws Exception {
        // the capture publishes the base64 of the binary JSON of MySQL: the document of the
        // source is {"k1":5}
        String base64 = Base64.getEncoder().encodeToString(hex("0001000d000b0002000505006b31"));
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.JSON), null, base64);
        assertEquals("{\"k1\":5}", recorder.value(1));
    }

    @Test
    @DisplayName("a JSON document is bound as an object in PostgreSQL")
    void aJsonDocumentInPostgres() throws Exception {
        String json = "{\"a\":1}";
        String base64 = Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        new ValueBinder(new PostgresDialect()).bind(statement, 1, column(ColumnSchema.JSON), null, base64);
        assertEquals(json, recorder.value(1));
        assertEquals(Types.OTHER, recorder.type(1));
    }

    @Test
    @DisplayName("a decimal keeps its exact value")
    void aDecimal() throws Exception {
        new ValueBinder(new MysqlDialect())
                .bind(statement, 1, column(ColumnSchema.DECIMAL), null, new BigDecimal("1234.5600"));
        assertEquals(new BigDecimal("1234.5600"), recorder.value(1));
    }

    @Test
    @DisplayName("a number that is written as text is bound as a number")
    void aNumberThatIsWrittenAsText() throws Exception {
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.INT), null, "42");
        assertEquals(42L, recorder.value(1));
    }

    @Test
    @DisplayName("an unsigned int keeps every digit")
    void anUnsignedIntKeepsEveryDigit() throws Exception {
        // An unsigned INT holds 4294967295: the value does not fit into a signed 32 bit
        // integer, and the truncation would write a negative number.
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.INT), null, 4294967295L);
        assertEquals(4294967295L, recorder.value(1));
    }

    @Test
    @DisplayName("a null is bound as a null of the type of the column")
    void aNull() throws Exception {
        new ValueBinder(new MysqlDialect()).bind(statement, 1, column(ColumnSchema.VARCHAR), null, null);
        assertNull(recorder.value(1));
        assertEquals(Types.VARCHAR, recorder.type(1));
    }

    @Test
    @DisplayName("the destination decides how the value is bound")
    void theDestinationDecides() throws Exception {
        // an INT of the source lands in a VARCHAR of the destination
        new ValueBinder(new MysqlDialect())
                .bind(statement, 1, column(ColumnSchema.INT), column(ColumnSchema.VARCHAR), 42);
        assertEquals("42", recorder.value(1));
    }

    @Test
    @DisplayName("a value that does not fit is refused")
    void aValueThatDoesNotFit() {
        ValueBinder binder = new ValueBinder(new MysqlDialect());
        ValueConversionException failure = assertThrows(
                ValueConversionException.class,
                () -> binder.bind(statement, 1, column(ColumnSchema.INT), null, "not a number"));
        assertTrue(
                failure.getMessage().contains("not a number"),
                "the failure does not carry the value: " + failure.getMessage());
        assertTrue(
                failure.getMessage().contains("'c'"), "the failure does not carry the column: " + failure.getMessage());
        assertEquals(ColumnSchema.INT, failure.targetType(), "the failure does not carry the type");
    }

    @Test
    @DisplayName("a value that does not fit the type of the destination says which kind of failure it is")
    void aValueThatDoesNotFitTheDestination() {
        // The column of the source is a text and the column of the destination is a number: the
        // mismatch of the schemas is not the fault of the value.
        ValueBinder binder = new ValueBinder(new MysqlDialect());
        ValueConversionException failure = assertThrows(
                ValueConversionException.class,
                () -> binder.bind(statement, 1, column(ColumnSchema.VARCHAR), column(ColumnSchema.INT), "abc"));
        assertTrue(
                failure.getMessage().contains(ColumnSchema.VARCHAR),
                "the failure does not carry the type of the source: " + failure.getMessage());
        assertTrue(
                failure.getMessage().contains(ColumnSchema.INT),
                "the failure does not carry the type of the destination: " + failure.getMessage());
        assertEquals(ColumnSchema.VARCHAR, failure.sourceType(), "the failure does not carry the source type");
    }

    @Test
    @DisplayName("the marker of the time of the day is removed")
    void theMarkerOfTheTime() {
        assertEquals("10:20:30.00000", ValueBinder.cleanTime("10:20:30.00000Z"));
        assertEquals("10:20:30", ValueBinder.cleanTime(" 10:20:30 "));
    }

    @Test
    @DisplayName("a boolean of the destination takes the 0 / 1 of the source")
    void aBooleanOfTheDestination() throws Exception {
        // a TINYINT(1) of the source lands in a boolean of the destination
        new ValueBinder(new PostgresDialect())
                .bind(statement, 1, column(ColumnSchema.TINYINT), column(ColumnSchema.BOOLEAN), 1);
        assertEquals(Boolean.TRUE, recorder.value(1));
        new ValueBinder(new PostgresDialect())
                .bind(statement, 2, column(ColumnSchema.TINYINT), column(ColumnSchema.BOOLEAN), 0);
        assertEquals(Boolean.FALSE, recorder.value(2));
    }

    @Test
    @DisplayName("a bit of the source is a boolean")
    void aBitOfTheSource() throws Exception {
        // the value of a BIT(1) is the byte that holds the bit
        String base64 = Base64.getEncoder().encodeToString(new byte[] {1});
        new ValueBinder(new PostgresDialect())
                .bind(statement, 1, column(ColumnSchema.BIT), column(ColumnSchema.BOOLEAN), base64);
        assertEquals(Boolean.TRUE, recorder.value(1));
    }

    @Test
    @DisplayName("a number that is not a boolean is refused")
    void aNumberThatIsNotABoolean() {
        ValueBinder binder = new ValueBinder(new PostgresDialect());
        // a boolean holds 0 or 1: the value will never land
        assertThrows(
                ValueConversionException.class,
                () -> binder.bind(statement, 1, column(ColumnSchema.TINYINT), column(ColumnSchema.BOOLEAN), 2));
    }
}
