package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * Unit tests of {@link CellDecoder}.
 *
 * <p>All the TIME_V2 test vectors come from the <b>measured</b> binlog bytes of the local
 * MySQL 8.0.46 (the table {@code t_time(id INT, s VARCHAR(32), t0 TIME(0), t1 TIME(3))},
 * the raw bytes dumped from the binlog after inserting 15 boundary values one by one),
 * they are not derived from the formula - if the formula is wrong the test is wrong too.
 */
class CellDecoderTest {

    private static ByteArrayInputStream stream(int... bytes) {
        byte[] buf = new byte[bytes.length];
        for (int i = 0; i < bytes.length; i++) {
            buf[i] = (byte) bytes[i];
        }
        return new ByteArrayInputStream(buf);
    }

    private static MySqlTime decodeTime(String hexBase, String hexFrac, int fsp) throws IOException {
        byte[] base = hex(hexBase);
        byte[] frac = hex(hexFrac);
        byte[] all = new byte[base.length + frac.length];
        System.arraycopy(base, 0, all, 0, base.length);
        System.arraycopy(frac, 0, all, base.length, frac.length);
        return CellDecoder.decodeTimeV2(new ByteArrayInputStream(all), fsp);
    }

    private static byte[] hex(String s) {
        int n = s.length() / 2;
        byte[] out = new byte[n];
        for (int i = 0; i < n; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    // ------------------------------------------------------------------
    // TIME_V2 - measured vectors
    // ------------------------------------------------------------------

    @Test
    @DisplayName("TIME_V2: the positive values (measured bytes)")
    void timeV2Positive() throws IOException {
        assertEquals("00:00:01.000000", decodeTime("800001", "", 0).toString());
        assertEquals("00:00:01.000000", decodeTime("800001", "0000", 3).toString());
        assertEquals("00:01:00.000000", decodeTime("800040", "0000", 3).toString());
        assertEquals("01:00:00.000000", decodeTime("801000", "0000", 3).toString());
        assertEquals("23:59:59.000000", decodeTime("817efb", "0000", 3).toString());
        // >= 24 hours: the decoding of the connector wraps around into 00:00:00
        assertEquals("24:00:00.000000", decodeTime("818000", "0000", 3).toString());
        assertEquals("100:00:00.000000", decodeTime("864000", "0000", 3).toString());
        assertEquals("838:59:59.000000", decodeTime("b46efb", "0000", 3).toString());
    }

    @Test
    @DisplayName("TIME_V2: the negative values (measured bytes)")
    void timeV2Negative() throws IOException {
        assertEquals("-00:00:01.000000", decodeTime("7fffff", "", 0).toString());
        assertEquals("-00:00:01.000000", decodeTime("7fffff", "0000", 3).toString());
        assertEquals("-01:00:00.000000", decodeTime("7ff000", "0000", 3).toString());
        assertEquals("-838:59:59.000000", decodeTime("4b9105", "0000", 3).toString());
    }

    @Test
    @DisplayName("TIME_V2: with a fraction (measured bytes)")
    void timeV2WithFraction() throws IOException {
        assertEquals("12:34:56.789000", decodeTime("80c8b8", "1ed2", 3).toString());
        assertEquals("-12:34:56.789000", decodeTime("7f3747", "e12e", 3).toString());
        assertEquals("00:00:00.001000", decodeTime("800000", "000a", 3).toString());
        // A negative fraction: the integer part has to "borrow 1", the fraction is stored in
        // two's complement
        assertEquals("-00:00:00.001000", decodeTime("7fffff", "fff6", 3).toString());
    }

    @Test
    @DisplayName("TIME_V2: the sign and the absolute value are separated")
    void timeV2Sign() throws IOException {
        MySqlTime negative = decodeTime("7fffff", "fff6", 3);
        assertTrue(negative.isNegative());
        assertEquals(0, negative.getHours());
        assertEquals(0, negative.getMinutes());
        assertEquals(0, negative.getSeconds());
        assertEquals(1000, negative.getMicros());
        assertEquals(-1000L, negative.toMicros());

        MySqlTime positive = decodeTime("800000", "000a", 3);
        assertTrue(!positive.isNegative());
        assertEquals(1000, positive.getMicros());
    }

    @Test
    @DisplayName("TIME_V2: the relation between fsp and the number of fraction digits")
    void timeV2FractionLength() {
        assertEquals(0, CellDecoder.fractionLength(0));
        assertEquals(1, CellDecoder.fractionLength(1));
        assertEquals(1, CellDecoder.fractionLength(2));
        assertEquals(2, CellDecoder.fractionLength(3));
        assertEquals(2, CellDecoder.fractionLength(4));
        assertEquals(3, CellDecoder.fractionLength(5));
        assertEquals(3, CellDecoder.fractionLength(6));
    }

    // ------------------------------------------------------------------
    // DATETIME_V2
    // ------------------------------------------------------------------

    @Test
    @DisplayName("DATETIME_V2: 40 bit big endian + 2 fraction bytes (measured bytes)")
    void datetimeV2() throws IOException {
        // 2024-01-15 13:45:30.123, fsp=3
        // The measured bytes: 99 b2 5e db 5e + 04 ce
        // The layout: after removing DATETIMEF_INT_OFS, bit22-38=(year*13+month), bit17-21=day,
        //       bit12-16=hour, bit6-11=minute, bit0-5=second,
        //       the fraction is 2 bytes big endian, in units of 10^-4 second (1230 -> 0.1230 second)
        LocalDateTime time = LocalDateTime.of(2024, 1, 15, 13, 45, 30, 123_000_000);
        assertEquals(time, CellDecoder.decodeDatetimeV2(stream(0x99, 0xb2, 0x5e, 0xdb, 0x5e, 0x04, 0xce), 3));
    }

    @Test
    @DisplayName("DATETIME_V2: the zero date returns null")
    void datetimeV2ZeroDate() throws IOException {
        // All zero (only the DATETIMEF_INT_OFS)
        assertNull(CellDecoder.decodeDatetimeV2(stream(0x80, 0x00, 0x00, 0x00, 0x00), 0));
    }

    @Test
    @DisplayName("DATETIME_V2: fsp=0 carries no fraction")
    void datetimeV2NoFraction() throws IOException {
        LocalDateTime time = LocalDateTime.of(2024, 1, 15, 13, 45, 30);
        assertEquals(time, CellDecoder.decodeDatetimeV2(stream(0x99, 0xb2, 0x5e, 0xdb, 0x5e), 0));
    }

    @Test
    @DisplayName("DATETIME_V2: a date that is not a date of the calendar is published as it is")
    void datetimeV2ThatIsNotACalendarDate() throws IOException {
        // 2024-02-30 12:34:56: MySQL accepts it when the sql_mode holds ALLOW_INVALID_DATES,
        // so the capture cannot refuse it (it would stop on that row for ever)
        assertEquals("2024-02-30T12:34:56.000", CellDecoder.decodeDatetimeV2(stream(0x99, 0xb2, 0xbc, 0xc8, 0xb8), 0));
    }

    @Test
    @DisplayName("DATETIME_V2: a date that is not a date of the calendar keeps the fraction")
    void datetimeV2ThatIsNotACalendarDateWithFraction() throws IOException {
        // 2024-02-30 12:34:56.123, fsp=3
        assertEquals(
                "2024-02-30T12:34:56.123000Z",
                CellDecoder.decodeDatetimeV2(stream(0x99, 0xb2, 0xbc, 0xc8, 0xb8, 0x04, 0xce), 3));
    }

    // ------------------------------------------------------------------
    // TIMESTAMP_V2
    // ------------------------------------------------------------------

    @Test
    @DisplayName("TIMESTAMP_V2: 4 bytes of epoch seconds + the fraction")
    void timestampV2() throws IOException {
        // epoch = 1705326330 = 2024-01-15T13:45:30Z
        // The fraction is 2 bytes big endian, in units of 10^-4 second: 0x04D2 = 1234 -> 0.1234 second
        Instant instant = CellDecoder.decodeTimestampV2(stream(0x65, 0xA5, 0x36, 0xFA, 0x04, 0xD2), 3);
        assertEquals(Instant.ofEpochSecond(1705326330L, 123_400_000L), instant);
    }

    // ------------------------------------------------------------------
    // DATE
    // ------------------------------------------------------------------

    @Test
    @DisplayName("DATE: 3 bytes little endian, the measured bytes 2f d0 0f -> 2024-01-15")
    void date() throws IOException {
        // The packing: (year << 9) | (month << 5) | day, the byte order is **little endian**
        assertEquals(LocalDate.of(2024, 1, 15), CellDecoder.decodeDate(stream(0x2f, 0xd0, 0x0f)));
    }

    @Test
    @DisplayName("DATE: the zero date returns null")
    void dateZero() throws IOException {
        assertNull(CellDecoder.decodeDate(stream(0x00, 0x00, 0x00)));
    }

    @Test
    @DisplayName("DATE: a date that is not a date of the calendar is published as it is")
    void dateThatIsNotACalendarDate() throws IOException {
        // 2024-02-30: MySQL accepts it when the sql_mode holds ALLOW_INVALID_DATES, so the
        // capture cannot refuse it (it would stop on that row for ever)
        assertEquals("2024-02-30", CellDecoder.decodeDate(stream(0x5e, 0xd0, 0x0f)));
    }

    @Test
    @DisplayName("DATE: a month that is not a month of the calendar is published as it is")
    void dateWithAMonthThatIsNotAMonth() throws IOException {
        // 2024-00-30: the zero month of a date that is not the zero date
        assertEquals("2024-00-30", CellDecoder.decodeDate(stream(0x1e, 0xd0, 0x0f)));
    }

    // ------------------------------------------------------------------
    // BIT
    // ------------------------------------------------------------------

    @Test
    @DisplayName("BIT: the big endian integer bytes, meta=(byte count-1)<<8|(bit count-(byte count-1)*8)")
    void bit() throws IOException {
        // BIT(10) = 512 -> 2 bytes big endian: 02 00
        byte[] raw = (byte[]) CellDecoder.decodeSpecial(ColumnType.BIT, 0x0102, 0, stream(0x02, 0x00));
        assertArrayEquals(new byte[] {0x02, 0x00}, raw);

        // BIT(1) = 1 -> 1 byte: 00
        byte[] one = (byte[]) CellDecoder.decodeSpecial(ColumnType.BIT, 0x0001, 0, stream(0x01));
        assertArrayEquals(new byte[] {0x01}, one);
    }

    @Test
    @DisplayName("BIT: the byte count of the value is the high byte of the metadata plus one")
    void bitByteCount() {
        assertEquals(1, CellDecoder.bitByteCount(0x0001), "a BIT(1) takes one byte");
        assertEquals(2, CellDecoder.bitByteCount(0x0101), "a BIT(9) takes two bytes");
        assertEquals(2, CellDecoder.bitByteCount(0x0102), "a BIT(10) takes two bytes");
        assertEquals(8, CellDecoder.bitByteCount(0x0708), "a BIT(64) takes eight bytes");
    }

    // ------------------------------------------------------------------
    // Variable length strings
    // ------------------------------------------------------------------

    @Test
    @DisplayName("VARCHAR: a 1 byte length prefix (metadata < 256)")
    void varcharShortPrefix() throws IOException {
        byte[] raw = (byte[]) CellDecoder.decodeSpecial(ColumnType.VARCHAR, 128, 0, stream(3, 'a', 'b', 'c'));
        assertArrayEquals("abc".getBytes(java.nio.charset.StandardCharsets.UTF_8), raw);
    }

    @Test
    @DisplayName("VARCHAR: a 2 byte length prefix (metadata >= 256), little endian")
    void varcharLongPrefix() throws IOException {
        // Measured: the length prefix is **little endian** (the prefix bytes of VARCHAR(300) are 2c 01)
        byte[] raw = (byte[]) CellDecoder.decodeSpecial(ColumnType.VARCHAR, 256, 0, stream(3, 0, 'a', 'b', 'c'));
        assertArrayEquals("abc".getBytes(java.nio.charset.StandardCharsets.UTF_8), raw);
    }

    @Test
    @DisplayName("STRING: the prefix length is decided by the typeSize")
    void stringUsesTypeSize() throws IOException {
        byte[] raw = (byte[]) CellDecoder.decodeSpecial(ColumnType.STRING, 0, 64, stream(3, 'x', 'y', 'z'));
        assertArrayEquals("xyz".getBytes(java.nio.charset.StandardCharsets.UTF_8), raw);
    }

    @Test
    @DisplayName("an unhandled type returns the UNHANDLED sentinel (null cannot be used, a zero date is null itself)")
    void unhandledSentinel() throws IOException {
        assertSame(CellDecoder.UNHANDLED, CellDecoder.decodeSpecial(ColumnType.LONG, 0, 4, stream(0, 0, 0, 1)));
    }

    // ------------------------------------------------------------------
    // Compact row array -> aligned by column index
    // ------------------------------------------------------------------

    @Test
    @DisplayName("align: it returns the array as it is when all the columns are in the row image")
    void alignFullRow() {
        Map<Long, TableMapEventData> tableMaps = new HashMap<>();
        tableMaps.put(1L, tableMap(new byte[] {3, 3}, new int[] {0, 0}));

        BitSet included = new BitSet();
        included.set(0);
        included.set(1);

        Serializable[] compact = {"a", "b"};
        Serializable[] aligned = CellDecoder.align(tableMaps, 1L, included, compact);
        assertArrayEquals(compact, aligned);
    }

    @Test
    @DisplayName("align: the absent columns are padded with AbsentValue, so the index equals the column index")
    void alignPartialRow() {
        Map<Long, TableMapEventData> tableMaps = new HashMap<>();
        tableMaps.put(1L, tableMap(new byte[] {3, 3, 3}, new int[] {0, 0, 0}));

        // Only the column 0 and the column 2 are in the row image
        BitSet included = new BitSet();
        included.set(0);
        included.set(2);

        Serializable[] compact = {"v0", "v2"};
        Serializable[] aligned = CellDecoder.align(tableMaps, 1L, included, compact);

        assertEquals(3, aligned.length);
        assertEquals("v0", aligned[0]);
        assertSame(AbsentValue.INSTANCE, aligned[1]);
        assertEquals("v2", aligned[2]);
    }

    @Test
    @DisplayName("align: it returns the array as it is when the TABLE_MAP cannot be found")
    void alignUnknownTable() {
        Serializable[] compact = {"a"};
        assertSame(compact, CellDecoder.align(new HashMap<>(), 99L, new BitSet(), compact));
    }

    private static TableMapEventData tableMap(byte[] types, int[] metas) {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(1L);
        data.setDatabase("demo");
        data.setTable("t_order");
        data.setColumnTypes(types);
        data.setColumnMetadata(metas);
        return data;
    }
}
