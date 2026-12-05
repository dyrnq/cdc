package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.io.Serializable;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Locale;
import java.util.Map;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * Decoder for the cells of a binlog row event that "have to be restored exactly".
 *
 * <p>The decoding that ships with the connector has precision / correctness problems on three
 * kinds of types, so we decode all of them ourselves:
 * <ul>
 *     <li>{@code TIME_V2}: the connector decodes the negative values and the values &gt;= 24h
 *         wrongly (the sign bit is ignored, the calendar wraps around);</li>
 *     <li>{@code DATETIME_V2 / TIMESTAMP_V2}: the connector only keeps milliseconds, so it loses
 *         precision when fsp=4~6;</li>
 *     <li>{@code VARCHAR / VAR_STRING / STRING}: the connector coerces the value to a string with
 *         UTF-8, which irreversibly corrupts the binary columns (VARBINARY/BINARY).</li>
 * </ul>
 *
 * <p>The binary layout of each type (verified against the local MySQL 8.0.46, the samples are in
 * {@code CellDecoderTest}):
 * <pre>
 * TIME_V2     : 3 bytes big endian base + ceil(fsp/2) fractional bytes
 *               the negative flag = bit23 (the highest bit) of base is 0
 *               P = negative ? (0x800000 - base - (fraction non zero ? 1 : 0)) : (base - 0x800000)
 *               seconds = P &amp; 0x3F, minutes = (P &gt;&gt;&gt; 6) &amp; 0x3F, hours = (P &gt;&gt;&gt; 12) &amp; 0x3FF
 *               signed fraction = negative ? (fracRaw - 2^(8*fracLen)) : fracRaw,
 *               micros = fraction * 10^(6-2*fracLen)
 *
 * DATETIME_V2 : 5 bytes big endian (40 bit)
 *               after removing DATETIMEF_INT_OFS:
 *               bit 0-5 seconds, 6-11 minutes, 12-16 hours, 17-21 day, 22-38 (year*13+month)
 *
 * TIMESTAMP_V2: 4 bytes big endian epoch seconds + fraction
 *
 * DATE        : 3 bytes <b>little endian</b>, packed into (year &lt;&lt; 9) | (month &lt;&lt; 5) | day
 *
 * BIT         : meta = (byte count-1) &lt;&lt; 8 | (bit count - (byte count-1)*8), the value is a
 *               big endian integer
 * </pre>
 */
public final class CellDecoder {

    /**
     * The offset of the integer part of DATETIME2 ({@code DATETIMEF_INT_OFS}).
     */
    private static final long DATETIMEF_INT_OFS = 0x8000000000L;

    /**
     * The offset of the integer part of TIME2 ({@code TIMEF_INT_OFS}).
     */
    private static final long TIMEF_INT_OFS = 0x800000L;

    /**
     * The conversion factor of the fractional seconds: {@code POW100[3 - fracLen]} = 10^(6-2*fracLen) micros.
     */
    private static final long[] POW100 = {1L, 100L, 10_000L};

    /**
     * The sentinel meaning "this type is not handled by this decoder".
     *
     * <p>The caller falls back to the decoding logic of the connector on this sentinel.
     * {@code null} cannot be used instead - the decoding result of a MySQL zero date is
     * {@code null} itself.
     */
    public static final Serializable UNHANDLED = new Serializable() {
        private static final long serialVersionUID = 1L;

        @Override
        public String toString() {
            return "<unhandled>";
        }
    };

    private CellDecoder() {}

    /**
     * Decodes a cell type that "has to be restored exactly".
     *
     * @param type     the binlog type of the column
     * @param metadata the column metadata (fsp for the time types, the maximum byte length for
     *                 the string types)
     * @param typeSize the actual length of the string type (only used by {@code STRING})
     * @param in       the input stream
     * @return the decoding result, {@link #UNHANDLED} when this type is not handled by this decoder
     * @throws IOException when the read fails
     */
    public static Serializable decodeSpecial(ColumnType type, int metadata, int typeSize, ByteArrayInputStream in)
            throws IOException {
        switch (type) {
            case TIME_V2:
                return decodeTimeV2(in, metadata);
            case DATETIME_V2:
                return decodeDatetimeV2(in, metadata);
            case TIMESTAMP_V2:
                return decodeTimestampV2(in, metadata);
            case DATE:
            case NEWDATE:
                return decodeDate(in);
            case BIT:
                return decodeBit(in, metadata);
            case VARCHAR:
            case VAR_STRING:
                // The connector uses the metadata to decide the byte count of the length prefix
                // for both of these types
                return readPrefixed(in, metadata < 256 ? 1 : 2);
            case STRING:
                // The connector uses the typeSize to decide the byte count of the length prefix
                // for STRING
                return readPrefixed(in, typeSize < 256 ? 1 : 2);
            default:
                return UNHANDLED;
        }
    }

    /**
     * Turns the "compact row array" decoded by the connector back into an array that is
     * "aligned by the table column index".
     *
     * <p>The array returned by the connector's {@code deserializeRow} has a length equal to the
     * number of columns that actually appear in the row image, and its index corresponds to the
     * i-th set bit of {@code includedColumns}, not to the i-th column of the table.
     * Here the absent columns are padded with {@link AbsentValue#INSTANCE}, so that the index
     * equals the column index.
     *
     * @param tableMaps        the TABLE_MAP cache
     * @param tableId          the table ID
     * @param includedColumns  the columns that actually appear in the row image
     * @param compact          the compact row array
     * @return the row array aligned by column index
     */
    public static Serializable[] align(
            Map<Long, TableMapEventData> tableMaps, long tableId, BitSet includedColumns, Serializable[] compact) {
        TableMapEventData tableMap = tableMaps.get(tableId);
        if (tableMap == null) {
            return compact;
        }
        int columnCount = tableMap.getColumnTypes().length;
        if (compact.length == columnCount) {
            // All the columns are in the row image (this is the case for an INSERT with
            // binlog_row_image=FULL)
            return compact;
        }
        Serializable[] aligned = new Serializable[columnCount];
        Arrays.fill(aligned, AbsentValue.INSTANCE);
        int index = 0;
        // The index in the compact array = the column index - the number of the columns that
        // "appear in the row image" before this one
        for (int i = 0; i < columnCount; i++) {
            if (!includedColumns.get(i)) {
                continue;
            }
            aligned[i] = compact[index++];
        }
        return aligned;
    }

    /**
     * Decodes {@code TIME_V2}.
     *
     * <p>The on-disk layout (the official MySQL algorithm, see {@code RowsLogBuffer} /
     * {@code binlog_event.h}):
     * <pre>
     * 3 bytes big endian: the integer part, the offset TIME_OFS = 0x800000
     *   intpart = beUint24 - TIME_OFS        (signed)
     *   the negative test: intpart &lt; 0, that is the highest bit of beUint24 is 0
     *   the layout: bit 12-21 hours (0-838), bit 6-11 minutes, bit 0-5 seconds
     * 1~3 bytes big endian: the fractional part
     *   it is stored in two's complement when negative, and the integer part has to "borrow 1":
     *       if (intpart &lt; 0 &amp;&amp; frac &gt; 0) { intpart++; frac -= (1 &lt;&lt; (8*fracLen)); }
     *   the absolute value = |intpart| + |frac|
     * </pre>
     *
     * @param in    the input stream
     * @param fsp   the fractional second precision 0~6
     * @return the TIME value
     * @throws IOException when the read fails
     */
    public static MySqlTime decodeTimeV2(ByteArrayInputStream in, int fsp) throws IOException {
        int fracLen = fractionLength(fsp);
        long base = readUnsigned(in, 3);
        long fracRaw = fracLen > 0 ? readUnsigned(in, fracLen) : 0L;

        boolean negative = (base & TIMEF_INT_OFS) == 0;
        long payload;
        long frac;
        if (negative) {
            // Negative value: the integer part borrows 1 (the fraction is "borrowed" out of the
            // integer part), the fraction is stored in two's complement.
            // The on-disk format of MySQL requires the borrow only when the fraction is non zero
            // (see the comment table of Canal RowsLogBuffer)
            payload = TIMEF_INT_OFS - base - (fracRaw != 0 ? 1 : 0);
            frac = (fracLen > 0 && fracRaw != 0) ? fracRaw - (1L << (8 * fracLen)) : 0L;
        } else {
            payload = base - TIMEF_INT_OFS;
            frac = fracRaw;
        }

        int seconds = (int) (payload & 0x3F);
        int minutes = (int) ((payload >>> 6) & 0x3F);
        int hours = (int) ((payload >>> 12) & 0x3FF);

        // The micros take the absolute value, the sign is carried by negative
        int micros = fracLen > 0 ? (int) (Math.abs(frac) * POW100[3 - fracLen]) : 0;
        return new MySqlTime(negative, hours, minutes, seconds, micros);
    }

    /**
     * Decodes {@code DATETIME_V2}.
     *
     * @param in  the input stream
     * @param fsp the fractional second precision 0~6
     * @return the local date time, {@code null} for a MySQL zero date, the text of the value
     *         when it is not a date of the calendar
     * @throws IOException when the read fails
     */
    public static Serializable decodeDatetimeV2(ByteArrayInputStream in, int fsp) throws IOException {
        // 40 bit big endian, the highest bit is the sign bit; only after removing the offset
        // are the low 39 bits the real "year month day hour minute second"
        long intpart = readUnsigned(in, 5) - DATETIMEF_INT_OFS;
        long yearMonth = (intpart >>> 22) & 0x1FFFFL;
        int year = (int) (yearMonth / 13);
        int month = (int) (yearMonth % 13);
        int day = (int) ((intpart >>> 17) & 0x1FL);
        int hour = (int) ((intpart >>> 12) & 0x1FL);
        int minute = (int) ((intpart >>> 6) & 0x3FL);
        int second = (int) (intpart & 0x3FL);
        int micros = decodeFraction(in, fsp);

        if (year == 0 && month == 0 && day == 0) {
            // The MySQL zero date (0000-00-00)
            return null;
        }
        try {
            return LocalDateTime.of(year, month, day, hour, minute, second, micros * 1000);
        } catch (DateTimeException e) {
            // The value is not a date of the calendar: MySQL accepts it when the sql_mode holds
            // ALLOW_INVALID_DATES, so the capture cannot refuse it (the capture would stop on
            // that row for ever). The value is published as it is, so that the destination
            // decides what to do with it.
            return dateTimeText(year, month, day, hour, minute, second, micros, fsp);
        }
    }

    /**
     * Decodes {@code DATE}.
     *
     * <p>3 bytes <b>little endian</b> (in the MySQL binlog a DATE is little endian, just like the
     * length prefix of a VARCHAR), packed into {@code (year << 9) | (month << 5) | day}.
     *
     * @param in the input stream
     * @return the date, {@code null} for a MySQL zero date, the text of the value when it is not
     *         a date of the calendar
     * @throws IOException when the read fails
     */
    public static Serializable decodeDate(ByteArrayInputStream in) throws IOException {
        byte[] raw = in.read(3);
        if (raw == null || raw.length != 3) {
            throw new IOException("truncated date value: expect 3 bytes");
        }
        int packed = (raw[0] & 0xFF) | ((raw[1] & 0xFF) << 8) | ((raw[2] & 0xFF) << 16);
        if (packed == 0) {
            // The zero date (0000-00-00)
            return null;
        }
        int year = packed >> 9;
        int month = (packed >> 5) & 0x0F;
        int day = packed & 0x1F;
        try {
            return LocalDate.of(year, month, day);
        } catch (DateTimeException e) {
            // The value is not a date of the calendar: the value is published as it is, so that
            // the destination decides what to do with it.
            return dateText(year, month, day);
        }
    }

    /**
     * The text of a date that is not a date of the calendar.
     *
     * <p>The text is the one of the contract ({@code yyyy-MM-dd}), so that the value that reaches
     * the destination is the value of the source.
     *
     * @param year  the year
     * @param month the month
     * @param day   the day
     * @return the text of the date
     */
    private static String dateText(int year, int month, int day) {
        return String.format(Locale.ROOT, "%04d-%02d-%02d", year, month, day);
    }

    /**
     * The text of a date and a time that are not a date of the calendar.
     *
     * <p>The text is the one of the contract: the fractional seconds are rendered with the
     * precision of the column ({@code .SSS} without a fraction, {@code .SSSSSSZ} with one).
     *
     * @param year   the year
     * @param month  the month
     * @param day    the day
     * @param hour   the hour
     * @param minute the minute
     * @param second the second
     * @param micros the microseconds
     * @param fsp    the fractional second precision of the column
     * @return the text of the date and the time
     */
    private static String dateTimeText(
            int year, int month, int day, int hour, int minute, int second, int micros, int fsp) {
        if (fsp <= 0) {
            return String.format(
                    Locale.ROOT, "%04d-%02d-%02dT%02d:%02d:%02d.000", year, month, day, hour, minute, second);
        }
        return String.format(
                Locale.ROOT, "%04d-%02d-%02dT%02d:%02d:%02d.%06dZ", year, month, day, hour, minute, second, micros);
    }

    /**
     * Decodes {@code BIT}.
     *
     * <p>The column metadata is 2 bytes: {@code (byte count-1) << 8 | (bit count - (byte count-1)*8)},
     * the value is stored as a <b>big endian integer</b> ({@code BIT(10)=512} is {@code 02 00}).
     *
     * <p>Here we return the raw bytes directly - the contract renders a BIT as base64, so the raw
     * bytes are the most faithful and the most reversible.
     *
     * @param in       the input stream
     * @param metadata the column metadata
     * @return the raw bytes
     * @throws IOException when the read fails
     */
    public static byte[] decodeBit(ByteArrayInputStream in, int metadata) throws IOException {
        int len = bitByteCount(metadata);
        if (len <= 0) {
            return new byte[0];
        }
        byte[] raw = in.read(len);
        if (raw == null || raw.length != len) {
            throw new IOException("truncated bit value: expect " + len + " bytes");
        }
        return raw;
    }

    /**
     * The number of bytes taken by the value of a BIT column.
     *
     * <p>The metadata of a BIT column is {@code (byte count-1) << 8 | (bit count - (byte count-1)*8)}:
     * the high byte is the byte count <b>minus one</b>, the low byte holds the bits that do not fit
     * in the bytes before. So the byte count is the high byte plus one (which is also the number of
     * bytes the value occupies on the disk).
     *
     * @param metadata the column metadata
     * @return the number of bytes
     */
    public static int bitByteCount(int metadata) {
        int nbits = ((metadata >> 8) * 8) + (metadata & 0xFF);
        return (nbits + 7) / 8;
    }

    /**
     * Decodes {@code TIMESTAMP_V2}.
     *
     * @param in  the input stream
     * @param fsp the fractional second precision 0~6
     * @return the instant
     * @throws IOException when the read fails
     */
    public static Instant decodeTimestampV2(ByteArrayInputStream in, int fsp) throws IOException {
        long epochSeconds = readUnsigned(in, 4);
        int micros = decodeFraction(in, fsp);
        return Instant.ofEpochSecond(epochSeconds, micros * 1000L);
    }

    /**
     * Decodes the legacy {@code TIMESTAMP} (4 bytes of epoch seconds).
     *
     * @param in the input stream
     * @return the instant
     * @throws IOException when the read fails
     */
    public static Instant decodeTimestamp(ByteArrayInputStream in) throws IOException {
        long epochSeconds = readUnsigned(in, 4);
        return Instant.ofEpochSecond(epochSeconds);
    }

    /**
     * Reads a variable length column of the form "length prefix + raw bytes".
     *
     * <p>It consumes exactly the same number of bytes as the connector's
     * {@code deserializeVarString} / {@code deserializeString}; the only difference is that it
     * returns the raw bytes instead of the coerced string.
     *
     * @param in         the input stream
     * @param prefixSize the byte count of the length prefix (1 or 2)
     * @return the raw bytes
     * @throws IOException when the read fails
     */
    public static byte[] readPrefixed(ByteArrayInputStream in, int prefixSize) throws IOException {
        int length = in.readInteger(prefixSize);
        if (length <= 0) {
            return new byte[0];
        }
        byte[] bytes = in.read(length);
        if (bytes == null || bytes.length != length) {
            throw new IOException("truncated column value: expect " + length + " bytes");
        }
        return bytes;
    }

    /**
     * Reads the fractional seconds part.
     *
     * @param in  the input stream
     * @param fsp the fractional second precision 0~6
     * @return the number of microseconds
     * @throws IOException when the read fails
     */
    public static int decodeFraction(ByteArrayInputStream in, int fsp) throws IOException {
        int fracLen = fractionLength(fsp);
        if (fracLen <= 0) {
            return 0;
        }
        long raw = readUnsigned(in, fracLen);
        return (int) (raw * POW100[3 - fracLen]);
    }

    /**
     * The number of bytes taken by the fractional seconds.
     *
     * @param fsp the fractional second precision 0~6
     * @return the number of bytes
     */
    public static int fractionLength(int fsp) {
        if (fsp <= 0) {
            return 0;
        }
        return (fsp + 1) / 2;
    }

    private static long readUnsigned(ByteArrayInputStream in, int length) throws IOException {
        byte[] bytes = in.read(length);
        if (bytes == null || bytes.length != length) {
            throw new IOException("truncated value: expect " + length + " bytes");
        }
        long value = 0;
        for (byte b : bytes) {
            value = (value << 8) | (b & 0xffL);
        }
        return value;
    }
}
