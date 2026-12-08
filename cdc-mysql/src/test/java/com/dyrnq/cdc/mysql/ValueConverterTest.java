package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.BitSet;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.mysql.ColumnMeta.Kind;

/**
 * Unit tests of {@link ValueConverter} - they pin down the type rendering rules of the JSON contract.
 */
class ValueConverterTest {

    private static ColumnMeta column(int jdbcType) {
        ColumnMeta column = new ColumnMeta();
        column.setJdbcType(jdbcType);
        return column;
    }

    @Test
    @DisplayName("the NULL and the absent columns are both rendered as null (the key is kept)")
    void nulls() {
        assertNull(ValueConverter.convert(column(Types.INTEGER), null, 0));
        assertNull(ValueConverter.convert(column(Types.INTEGER), AbsentValue.INSTANCE, 0));
    }

    @Test
    @DisplayName("integers: output as they are")
    void integers() {
        assertEquals(42, ValueConverter.convert(column(Types.INTEGER), 42, 0));
        assertEquals(42L, ValueConverter.convert(column(Types.BIGINT), 42L, 0));
        assertEquals((short) 7, ValueConverter.convert(column(Types.SMALLINT), (short) 7, 0));
    }

    @Test
    @DisplayName("the unsigned integers are reinterpreted as unsigned (the connector always decodes them as signed)")
    void unsignedIntegers() {
        ColumnMeta tiny = column(Types.TINYINT);
        tiny.setUnsigned(true);
        assertEquals(255, ValueConverter.convert(tiny, -1, 0));

        ColumnMeta small = column(Types.SMALLINT);
        small.setUnsigned(true);
        assertEquals(65535, ValueConverter.convert(small, -1, 0));

        ColumnMeta integer = column(Types.INTEGER);
        integer.setUnsigned(true);
        assertEquals(4294967295L, ValueConverter.convert(integer, -1, 0));

        ColumnMeta big = column(Types.BIGINT);
        big.setUnsigned(true);
        Object value = ValueConverter.convert(big, -1L, 0);
        assertInstanceOf(BigInteger.class, value);
        assertEquals(new BigInteger("18446744073709551615"), value);
    }

    @Test
    @DisplayName("DECIMAL is passed through as it is (exact decimal, never converted to double)")
    void decimal() {
        BigDecimal amount = new BigDecimal("12345.6789");
        assertEquals(amount, ValueConverter.convert(column(Types.DECIMAL), amount, 0));
    }

    @Test
    @DisplayName("DATE is rendered as yyyy-MM-dd")
    void date() {
        java.sql.Date date = java.sql.Date.valueOf("2024-01-15");
        assertEquals("2024-01-15", ValueConverter.convert(column(Types.DATE), date, 0));
    }

    @Test
    @DisplayName("DATETIME: fsp=0 gives three decimals, fsp>0 gives six decimals")
    void dateTime() {
        LocalDateTime time = LocalDateTime.of(2024, 1, 15, 13, 45, 30, 123456000);
        assertEquals("2024-01-15T13:45:30.123", ValueConverter.convert(column(Types.TIMESTAMP), time, 0));
        assertEquals("2024-01-15T13:45:30.123456Z", ValueConverter.convert(column(Types.TIMESTAMP), time, 3));
    }

    @Test
    @DisplayName("TIMESTAMP is rendered in UTC")
    void timestamp() {
        Instant instant = Instant.parse("2024-01-15T13:45:30.123456Z");
        assertEquals("2024-01-15T13:45:30.123456Z", ValueConverter.convert(column(Types.TIMESTAMP), instant, 6));
    }

    @Test
    @DisplayName("TIME is rendered as HH:mm:ss.SSSSSSZ, the minus sign is kept")
    void time() {
        assertEquals(
                "13:45:30.123000Z",
                ValueConverter.convert(column(Types.TIME), new MySqlTime(false, 13, 45, 30, 123000), 0));
        assertEquals(
                "-12:34:56.789000Z",
                ValueConverter.convert(column(Types.TIME), new MySqlTime(true, 12, 34, 56, 789000), 0));
        assertEquals(
                "838:59:59.000000Z",
                ValueConverter.convert(column(Types.TIME), new MySqlTime(false, 838, 59, 59, 0), 0));
    }

    @Test
    @DisplayName("a binary column is rendered as base64, a text column is decoded as UTF-8")
    void bytes() {
        byte[] raw = {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF};

        ColumnMeta binary = column(Types.VARBINARY);
        binary.setBinary(true);
        assertEquals("3q2+7w==", ValueConverter.convert(binary, raw, 0));

        ColumnMeta text = column(Types.VARCHAR);
        text.setBinary(false);
        assertEquals("åäö", ValueConverter.convert(text, "åäö".getBytes(java.nio.charset.StandardCharsets.UTF_8), 0));
    }

    @Test
    @DisplayName("the text of a column is decoded with the charset of the column")
    void theCharsetOfTheColumn() {
        // the bytes of "中文" in GBK: they are not valid UTF-8, so decoding them as UTF-8 would
        // replace every one of them with U+FFFD and the text would be lost
        byte[] gbk = {(byte) 0xD6, (byte) 0xD0, (byte) 0xCE, (byte) 0xC4};

        ColumnMeta column = column(Types.VARCHAR);
        column.setCharset("gbk");
        assertEquals("中文", ValueConverter.convert(column, gbk, 0));

        // the same bytes decoded as UTF-8: the text is mangled
        ColumnMeta utf8 = column(Types.VARCHAR);
        assertEquals("����", ValueConverter.convert(utf8, gbk, 0));
    }

    @Test
    @DisplayName("a column whose charset is not known is decoded as UTF-8")
    void anUnknownCharset() {
        // the bytes of "中文" in GBK
        byte[] gbk = {(byte) 0xD6, (byte) 0xD0, (byte) 0xCE, (byte) 0xC4};

        ColumnMeta column = column(Types.VARCHAR);
        column.setCharset("armscii8");
        assertEquals("����", ValueConverter.convert(column, gbk, 0));
    }

    @Test
    @DisplayName("the text of a latin1 column keeps its characters")
    void latin1() {
        // "café" in latin1 (the é is 0xE9)
        byte[] latin1 = {0x63, 0x61, 0x66, (byte) 0xE9};

        ColumnMeta column = column(Types.VARCHAR);
        column.setCharset("latin1");
        assertEquals("café", ValueConverter.convert(column, latin1, 0));
    }

    @Test
    @DisplayName("a BIT is rendered as the base64 of a fixed length byte array")
    void bitSet() {
        ColumnMeta bit = column(Types.BIT);
        bit.setBinary(true);

        BitSet bits = new BitSet();
        bits.set(0);
        // The metadata of a BIT(1) is (byte count-1) << 8 | (bit count-(byte count-1)*8) = 1:
        // the value takes one byte
        assertEquals("AQ==", ValueConverter.convert(bit, bits, 0x0001));

        // The connector reverses the big endian integer before putting it into the BitSet,
        // so the rendering has to flip it back:
        // BIT(10)=512 -> 02 00 on the disk (not 00 02)
        BitSet wide = new BitSet();
        wide.set(9);
        // The metadata of a BIT(10) is 1 << 8 | (10-8) = 0x0102: the value takes two bytes
        assertEquals("AgA=", ValueConverter.convert(bit, wide, 0x0102));
    }

    @Test
    @DisplayName("the byte count of a BIT comes from the metadata of the column")
    void bitByteCount() {
        ColumnMeta bit = column(Types.BIT);
        bit.setBinary(true);

        // The metadata of a BIT(9) is 1 << 8 | (9-8) = 0x0101: the value takes two bytes
        // (the high byte is the byte count minus one)
        BitSet bits = new BitSet();
        bits.set(8);
        assertEquals("AQA=", ValueConverter.convert(bit, bits, 0x0101));
    }

    @Test
    @DisplayName("a BIT column given the raw bytes directly is rendered as base64")
    void bitBytes() {
        ColumnMeta bit = column(Types.BIT);
        bit.setBinary(true);
        assertEquals("AgA=", ValueConverter.convert(bit, new byte[] {0x02, 0x00}, 0x0102));
    }

    @Test
    @DisplayName("DATE (LocalDate) is rendered as yyyy-MM-dd")
    void localDate() {
        assertEquals("2024-01-15", ValueConverter.convert(column(Types.DATE), java.time.LocalDate.of(2024, 1, 15), 0));
    }

    @Test
    @DisplayName("an ENUM is restored into a string from its 1 based index")
    void enumColumn() {
        ColumnMeta column = column(Types.INTEGER);
        column.setKind(Kind.ENUM);
        column.setEnumValues(List.of("red", "green", "blue"));

        assertEquals("red", ValueConverter.convert(column, 1, 0));
        assertEquals("blue", ValueConverter.convert(column, 3, 0));
        assertEquals("", ValueConverter.convert(column, 0, 0));
        assertEquals("", ValueConverter.convert(column, 9, 0));
    }

    @Test
    @DisplayName("an ENUM whose candidate value holds a control character is rendered as it is")
    void enumColumnWithAControlCharacter() {
        ColumnMeta column = column(Types.INTEGER);
        column.setKind(Kind.ENUM);
        // the candidate values are decoded when the COLUMN_TYPE of the source is parsed
        column.setEnumValues(List.of("line1\nline2", "a\\b", "q'r"));

        assertEquals("line1\nline2", ValueConverter.convert(column, 1, 0));
        assertEquals("a\\b", ValueConverter.convert(column, 2, 0));
        assertEquals("q'r", ValueConverter.convert(column, 3, 0));
    }

    @Test
    @DisplayName("a SET is restored into a comma separated string from its bit mask")
    void setColumn() {
        ColumnMeta column = column(Types.INTEGER);
        column.setKind(Kind.SET);
        column.setEnumValues(List.of("a", "b", "c"));

        assertEquals("a,c", ValueConverter.convert(column, 0b101, 0));
        assertEquals("b", ValueConverter.convert(column, 0b010, 0));
        assertEquals("", ValueConverter.convert(column, 0, 0));
    }

    @Test
    @DisplayName("the millisecond precision timestamp of the connector is rendered as a DATETIME")
    void legacyTimestamp() {
        // 1705326330123 = 2024-01-15T13:45:30.123Z
        java.util.Date date = new java.util.Date(1705326330123L);
        assertEquals("2024-01-15T13:45:30.123", ValueConverter.convert(column(Types.TIMESTAMP), date, 0));
    }
}
