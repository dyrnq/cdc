package com.dyrnq.cdc.mysql;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.BitSet;
import java.util.List;
import com.dyrnq.cdc.mysql.ColumnMeta.Kind;

/**
 * Conversion from a binlog value to a JSON value.
 *
 * <p>The contract (the body keeps a fixed structure, the type rendering rules are in
 * the table below):
 * <table border="1">
 *   <caption>Type mapping</caption>
 *   <tr><th>MySQL type</th><th>JSON</th></tr>
 *   <tr><td>integer (including the UNSIGNED reinterpretation)</td><td>number</td></tr>
 *   <tr><td>FLOAT / DOUBLE</td><td>number</td></tr>
 *   <tr><td>DECIMAL</td><td>exact decimal (scientific notation is forbidden)</td></tr>
 *   <tr><td>DATE</td><td>{@code yyyy-MM-dd}</td></tr>
 *   <tr><td>DATETIME(fsp=0)</td><td>{@code yyyy-MM-dd'T'HH:mm:ss.SSS}</td></tr>
 *   <tr><td>DATETIME(fsp&gt;0)</td><td>{@code yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'}</td></tr>
 *   <tr><td>TIMESTAMP</td><td>same as DATETIME (rendered in UTC)</td></tr>
 *   <tr><td>TIME</td><td>{@code HH:mm:ss.SSSSSSZ} (may be negative)</td></tr>
 *   <tr><td>CHAR / VARCHAR / TEXT / ENUM / SET</td><td>string</td></tr>
 *   <tr><td>BINARY / VARBINARY / BLOB / JSON / GEOMETRY / BIT</td><td>base64 string</td></tr>
 *   <tr><td>NULL</td><td>null (the key is kept)</td></tr>
 * </table>
 *
 * <p><b>Time zone discipline</b>: a DATETIME in the binlog is a "wall clock", the connector
 * encodes it as a UTC instant, so this class always renders it in UTC - that way the output is
 * the same no matter which time zone the capture process runs in.
 */
public final class ValueConverter {

    private static final DateTimeFormatter DATETIME_NO_FSP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS");

    private static final DateTimeFormatter DATETIME_WITH_FSP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'");

    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private static final BigInteger UNSIGNED_64 = new BigInteger("18446744073709551615");

    private ValueConverter() {}

    /**
     * Converts the value of one cell.
     *
     * @param column     column metadata
     * @param raw        the raw value decoded from the binlog
     * @param binlogMeta the metadata of that column in the TABLE_MAP
     *                    (the fractional second precision for the time types, the byte count of
     *                    the BIT minus one for a BIT)
     * @return the JSON value
     */
    public static Object convert(ColumnMeta column, Object raw, int binlogMeta) {
        if (raw == null || raw == AbsentValue.INSTANCE) {
            return null;
        }
        if (raw instanceof MySqlTime) {
            return formatTime((MySqlTime) raw);
        }
        if (raw instanceof LocalDateTime) {
            return formatDateTime((LocalDateTime) raw, binlogMeta);
        }
        if (raw instanceof LocalDate) {
            return formatDate((LocalDate) raw);
        }
        if (raw instanceof Instant) {
            return formatDateTime(LocalDateTime.ofInstant((Instant) raw, ZoneOffset.UTC), binlogMeta);
        }
        if (raw instanceof java.sql.Date) {
            return formatDate((java.sql.Date) raw);
        }
        if (raw instanceof java.util.Date) {
            // The DATETIME decoded by the connector itself (millisecond precision)
            LocalDateTime time = LocalDateTime.ofInstant(((java.util.Date) raw).toInstant(), ZoneOffset.UTC);
            return DATETIME_NO_FSP.format(time);
        }
        if (raw instanceof BigDecimal || raw instanceof BigInteger) {
            return raw;
        }
        if (raw instanceof byte[]) {
            return renderBytes(column, (byte[]) raw);
        }
        if (raw instanceof BitSet) {
            // The metadata of a BIT is (byte count-1) << 8 | ..., so the byte count is the high
            // byte plus one (see CellDecoder.bitByteCount)
            byte[] bytes = bitSetToBytes((BitSet) raw, CellDecoder.bitByteCount(binlogMeta));
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (raw instanceof Number) {
            return renderNumber(column, (Number) raw);
        }
        if (raw instanceof String) {
            return raw;
        }
        return raw;
    }

    /**
     * Renders a binary column as base64, decodes a text column with the charset of the column.
     *
     * <p>The bytes of a text column are the bytes of the charset of that column: a column of
     * {@code gbk} holds its text in GBK, and decoding it as UTF-8 would replace every byte that
     * is not valid UTF-8 with U+FFFD - the text would be lost. A column whose charset is unknown
     * (the source does not say) is decoded as UTF-8.
     *
     * @param column column metadata
     * @param bytes  the raw bytes
     * @return a base64 string or a string
     */
    private static Object renderBytes(ColumnMeta column, byte[] bytes) {
        if (column != null && column.isBinary()) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        Charset charset = column == null ? MySqlCharsets.DEFAULT : MySqlCharsets.of(column.getCharset());
        return new String(bytes, charset);
    }

    /**
     * Renders an integer: an unsigned column is reinterpreted as unsigned,
     * an ENUM / SET is rendered as a string.
     *
     * @param column column metadata
     * @param number the value
     * @return the JSON value
     */
    private static Object renderNumber(ColumnMeta column, Number number) {
        if (column == null) {
            return number;
        }
        Kind kind = column.getKind();
        if (kind == Kind.ENUM) {
            int index = number.intValue();
            List<String> values = column.getEnumValues();
            if (index <= 0 || index > values.size()) {
                return "";
            }
            return values.get(index - 1);
        }
        if (kind == Kind.SET) {
            long mask = number.longValue();
            List<String> values = column.getEnumValues();
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < values.size(); i++) {
                if ((mask & (1L << i)) != 0) {
                    if (sb.length() > 0) {
                        sb.append(',');
                    }
                    sb.append(values.get(i));
                }
            }
            return sb.toString();
        }
        if (column.isUnsigned()) {
            return reinterpretUnsigned(number, column.getJdbcType());
        }
        return number;
    }

    /**
     * Reinterprets a signed integer as unsigned.
     *
     * <p>The connector always decodes integers as signed ({@code BIGINT UNSIGNED} yields -1),
     * here it is turned back into the real unsigned value.
     *
     * @param number   the value
     * @param jdbcType the JDBC type
     * @return the unsigned value
     */
    static Object reinterpretUnsigned(Number number, int jdbcType) {
        switch (jdbcType) {
            case Types.TINYINT:
                return number.intValue() & 0xFF;
            case Types.SMALLINT:
                return number.intValue() & 0xFFFF;
            case Types.INTEGER:
                return number.intValue() & 0xFFFFFFFFL;
            case Types.BIGINT:
                return BigInteger.valueOf(number.longValue()).and(UNSIGNED_64);
            default:
                return number;
        }
    }

    /**
     * Renders a BIT value as base64 of a fixed length byte array.
     *
     * <p>The connector's {@code readBitSet(bits, false)} <b>reverses</b> the big endian integer
     * byte order before putting it into a {@link BitSet}, so the i-th bit of the {@code BitSet}
     * equals the i-th bit of the big endian integer (the low bits on the left), while
     * {@link BitSet#toByteArray()} gives the <b>little endian</b> bytes of that integer.
     * To restore the big endian bytes as stored on the MySQL disk we have to flip them back.
     *
     * @param bits         the bit set
     * @param expectedByte the expected byte count (the number of bytes the value takes on the disk,
     *                     see {@link CellDecoder#bitByteCount(int)})
     * @return the byte array
     */
    static byte[] bitSetToBytes(BitSet bits, int expectedByte) {
        byte[] littleEndian = bits.toByteArray();
        if (expectedByte <= 0) {
            return littleEndian;
        }
        byte[] out = new byte[expectedByte];
        // Right-align the little endian bytes into the low end of the big endian buffer,
        // then reverse the byte order as a whole
        for (int i = 0; i < littleEndian.length; i++) {
            int target = expectedByte - littleEndian.length + i;
            if (target >= 0 && target < expectedByte) {
                out[expectedByte - 1 - target] = littleEndian[i];
            }
        }
        return out;
    }

    /**
     * Renders a TIME.
     *
     * @param time the TIME value
     * @return a string of the form {@code 13:45:30.123000Z} / {@code -12:34:56.789000Z}
     */
    public static String formatTime(MySqlTime time) {
        StringBuilder sb = new StringBuilder(24);
        if (time.isNegative()) {
            sb.append('-');
        }
        sb.append(String.format(
                "%02d:%02d:%02d.%06d", time.getHours(), time.getMinutes(), time.getSeconds(), time.getMicros()));
        sb.append('Z');
        return sb.toString();
    }

    /**
     * Renders a DATETIME / TIMESTAMP.
     *
     * @param time       the local time
     * @param binlogMeta the TABLE_MAP metadata of that column (the fractional second precision)
     * @return a string of the form {@code 2024-01-15T13:45:30.000}
     *         or {@code 2024-01-15T13:45:30.123000Z}
     */
    public static String formatDateTime(LocalDateTime time, int binlogMeta) {
        int fsp = binlogMeta & 0xFF;
        if (fsp <= 0) {
            return DATETIME_NO_FSP.format(time);
        }
        return DATETIME_WITH_FSP.format(time);
    }

    /**
     * Renders a DATE.
     *
     * @param date the date
     * @return a string of the form {@code 2024-01-15}
     */
    public static String formatDate(java.sql.Date date) {
        // java.sql.Date.toInstant() throws UnsupportedOperationException,
        // so we have to go through toLocalDate()
        return DATE_FMT.format(date.toLocalDate());
    }

    /**
     * Renders a DATE.
     *
     * @param date the date
     * @return a string of the form {@code 2024-01-15}
     */
    public static String formatDate(LocalDate date) {
        return DATE_FMT.format(date);
    }
}
