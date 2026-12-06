package com.dyrnq.cdc.sink.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.json.JsonDocuments;

/**
 * The binding of the values of a row to the parameters of a statement.
 *
 * <p>The body of a message only carries the values, rendered by the rules of the capture
 * ({@code cdc-mysql/.../ValueConverter.java}): a date is a string, a binary value is a base64
 * string, a decimal is an exact decimal.
 *
 * <p>The <b>target</b> decides how a value is bound - it is the column of the destination that
 * has to be filled - and the <b>source</b> decides how the value is written: a value of a binary
 * column of the source is a base64 string, and it is only decoded when the column of the
 * destination is a binary one as well.
 */
public class ValueBinder {

    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private final JdbcDialect dialect;

    public ValueBinder(JdbcDialect dialect) {
        this.dialect = dialect;
    }

    /**
     * Binds one value.
     *
     * <p>A value that does not fit the type of the column is refused with a
     * {@link ValueConversionException}: the conversion fails in the same way on every attempt, so
     * the change will never land and the landing has to say so.
     *
     * @param statement the statement
     * @param index     the index of the parameter
     * @param source    the schema of the column of the source
     * @param target    the schema of the column of the destination, {@code null} when the
     *                  destination has no such column (the source decides then)
     * @param value     the value of the row
     * @throws SQLException when the parameter cannot be bound
     * @throws ValueConversionException when the value does not fit the type of the column
     */
    public void bind(PreparedStatement statement, int index, ColumnSchema source, ColumnSchema target, Object value)
            throws SQLException {
        ColumnSchema column = target == null ? source : target;
        if (value == null) {
            statement.setNull(index, jdbcType(column));
            return;
        }
        try {
            bindValue(statement, index, source, column, value);
        } catch (IllegalArgumentException | DateTimeException e) {
            // The value does not fit the type of the column: the change will never land. The
            // failure is permanent, so that the landing does not retry it for ever.
            // A date or a time that cannot be parsed is such a failure too: the parsing throws
            // a DateTimeException, which is not an IllegalArgumentException, and it would
            // escape the landing (which would retry the batch for ever).
            throw new ValueConversionException(
                    column.name(), source == null ? null : source.type(), column.type(), value, e);
        }
    }

    /**
     * Binds one value that is not null.
     *
     * @param statement the statement
     * @param index     the index of the parameter
     * @param source    the schema of the column of the source
     * @param column    the schema of the column the value is bound to
     * @param value     the value of the row
     * @throws SQLException when the parameter cannot be bound
     */
    private void bindValue(
            PreparedStatement statement, int index, ColumnSchema source, ColumnSchema column, Object value)
            throws SQLException {
        switch (column.type()) {
            case ColumnSchema.BOOLEAN:
                statement.setObject(index, toBoolean(source, value));
                break;
            case ColumnSchema.TINYINT:
            case ColumnSchema.SMALLINT:
            case ColumnSchema.YEAR:
                statement.setObject(index, toLong(value).intValue());
                break;
            case ColumnSchema.INT:
                // An unsigned INT holds 4294967295: the value does not fit into a signed 32
                // bit integer, and the truncation would write a negative number (or a zero,
                // when the database clamps the value instead of refusing it). The value is
                // bound as a long, so that the database writes it (the column of the
                // destination is unsigned) or refuses it (it is not), instead of the value
                // being changed on the way.
                statement.setObject(index, toLong(value).longValue());
                break;
            case ColumnSchema.BIGINT:
                statement.setObject(index, toBigInteger(value));
                break;
            case ColumnSchema.DECIMAL:
                statement.setBigDecimal(index, toDecimal(value));
                break;
            case ColumnSchema.FLOAT:
                statement.setObject(index, toDouble(value).floatValue());
                break;
            case ColumnSchema.DOUBLE:
                statement.setObject(index, toDouble(value));
                break;
            case ColumnSchema.DATE:
                statement.setObject(index, toDate(value));
                break;
            case ColumnSchema.DATETIME:
                statement.setObject(index, toDateTime(value));
                break;
            case ColumnSchema.TIME:
                dialect.bindTime(statement, index, cleanTime(toText(value)));
                break;
            case ColumnSchema.BLOB:
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                statement.setBytes(index, toBytes(source, value));
                break;
            case ColumnSchema.JSON:
                // the capture publishes the binary JSON of MySQL: the text of the document is
                // what the column of the destination takes
                dialect.bindJson(statement, index, JsonDocuments.text(toBytes(source, value)));
                break;
            default:
                statement.setString(index, toText(value));
                break;
        }
    }

    /**
     * The JDBC type of a column, used for the null values.
     *
     * @param column the schema of the column
     * @return the JDBC type
     */
    public static int jdbcType(ColumnSchema column) {
        switch (column.type()) {
            case ColumnSchema.BOOLEAN:
                return Types.BOOLEAN;
            case ColumnSchema.TINYINT:
                return Types.TINYINT;
            case ColumnSchema.SMALLINT:
            case ColumnSchema.YEAR:
                return Types.SMALLINT;
            case ColumnSchema.INT:
                return Types.INTEGER;
            case ColumnSchema.BIGINT:
                return Types.BIGINT;
            case ColumnSchema.DECIMAL:
                return Types.DECIMAL;
            case ColumnSchema.FLOAT:
                return Types.REAL;
            case ColumnSchema.DOUBLE:
                return Types.DOUBLE;
            case ColumnSchema.CHAR:
                return Types.CHAR;
            case ColumnSchema.VARCHAR:
            case ColumnSchema.ENUM:
            case ColumnSchema.SET:
                return Types.VARCHAR;
            case ColumnSchema.TEXT:
                return Types.LONGVARCHAR;
            case ColumnSchema.BLOB:
                return Types.BLOB;
            case ColumnSchema.BIT:
            case ColumnSchema.GEOMETRY:
                return Types.BINARY;
            case ColumnSchema.JSON:
                return Types.OTHER;
            case ColumnSchema.DATE:
                return Types.DATE;
            case ColumnSchema.DATETIME:
                return Types.TIMESTAMP;
            case ColumnSchema.TIME:
                return Types.TIME;
            default:
                return Types.VARCHAR;
        }
    }

    /**
     * Removes the trailing {@code Z} of a time of the day.
     *
     * <p>The capture renders a time as {@code HH:mm:ss[.SSSSSS]Z}; the {@code Z} is the marker of
     * the UTC wall clock, not a part of the value.
     *
     * @param value the value
     * @return the value without the marker
     */
    public static String cleanTime(String value) {
        String text = value.trim();
        return text.endsWith("Z") ? text.substring(0, text.length() - 1) : text;
    }

    /**
     * @param value the value
     * @return the value as text
     */
    public static String toText(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return String.valueOf(value);
    }

    /**
     * The value as a boolean.
     *
     * <p>The value of a {@code TINYINT(1)} of the source is a number (0 or 1), the value of a
     * {@code BIT(1)} is the byte that holds the bit. A value that is neither 0 nor 1 does not fit
     * into a boolean: it is refused, because it will never land.
     *
     * @param source the schema of the column of the source
     * @param value  the value
     * @return the value as a boolean
     */
    public static Boolean toBoolean(ColumnSchema source, Object value) {
        if (value instanceof Boolean flag) {
            return flag;
        }
        if (source != null && (ColumnSchema.BIT.equals(source.type()) || ColumnSchema.BLOB.equals(source.type()))) {
            // the value of a bit column is binary: the bit is the first byte
            byte[] bytes = toBytes(source, value);
            if (bytes.length != 1 || (bytes[0] & 0xFF) > 1) {
                throw new IllegalArgumentException("illegal boolean: '" + toText(value) + "'");
            }
            return bytes[0] != 0;
        }
        if (value instanceof Number number) {
            return toBit(number);
        }
        String text = toText(value).trim().toLowerCase(java.util.Locale.ROOT);
        switch (text) {
            case "0":
            case "f":
            case "false":
            case "n":
            case "no":
            case "off":
                return Boolean.FALSE;
            case "1":
            case "t":
            case "true":
            case "y":
            case "yes":
            case "on":
                return Boolean.TRUE;
            default:
                throw new IllegalArgumentException("illegal boolean: '" + text + "'");
        }
    }

    /**
     * A number as a boolean.
     *
     * @param number the number
     * @return the number as a boolean
     */
    private static Boolean toBit(Number number) {
        long value = number.longValue();
        if (value != 0 && value != 1) {
            throw new IllegalArgumentException("illegal boolean: '" + number + "'");
        }
        return value == 1;
    }

    /**
     * @param value the value
     * @return the value as a number
     */
    private static Number toLong(Object value) {
        if (value instanceof Number number) {
            return number;
        }
        if (value instanceof Boolean flag) {
            return flag ? 1L : 0L;
        }
        String text = toText(value).trim();
        try {
            return new BigDecimal(text).longValue();
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("illegal number: '" + text + "'", e);
        }
    }

    /**
     * @param value the value
     * @return the value as an integer of any size
     */
    private static BigInteger toBigInteger(Object value) {
        if (value instanceof BigInteger integer) {
            return integer;
        }
        if (value instanceof BigDecimal decimal) {
            return decimal.toBigInteger();
        }
        if (value instanceof Number number) {
            return BigInteger.valueOf(number.longValue());
        }
        if (value instanceof Boolean flag) {
            return flag ? BigInteger.ONE : BigInteger.ZERO;
        }
        String text = toText(value).trim();
        try {
            return new BigDecimal(text).toBigInteger();
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("illegal number: '" + text + "'", e);
        }
    }

    /**
     * @param value the value
     * @return the value as an exact decimal
     */
    private static BigDecimal toDecimal(Object value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof BigInteger integer) {
            return new BigDecimal(integer);
        }
        if (value instanceof Number number) {
            return new BigDecimal(number.toString());
        }
        return new BigDecimal(toText(value).trim());
    }

    /**
     * @param value the value
     * @return the value as a double
     */
    private static Double toDouble(Object value) {
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        try {
            return Double.valueOf(toText(value).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("illegal number: '" + value + "'", e);
        }
    }

    /**
     * @param value the value ({@code yyyy-MM-dd})
     * @return the value as a date
     */
    private static LocalDate toDate(Object value) {
        if (value instanceof LocalDate date) {
            return date;
        }
        String text = toText(value).trim();
        try {
            return LocalDate.parse(text, DATE_FMT);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("illegal date: '" + text + "'", e);
        }
    }

    /**
     * @param value the value ({@code yyyy-MM-dd'T'HH:mm:ss[.SSS...]})
     * @return the value as a date and a time
     */
    private static LocalDateTime toDateTime(Object value) {
        if (value instanceof LocalDateTime dateTime) {
            return dateTime;
        }
        String text = toText(value).trim();
        // the capture renders the fractional seconds with a trailing Z, the wall clock is UTC
        if (text.endsWith("Z")) {
            text = text.substring(0, text.length() - 1);
        }
        try {
            return LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("illegal date and time: '" + text + "'", e);
        }
    }

    /**
     * The bytes of a value.
     *
     * <p>A value of a binary column of the source is a base64 string (the same goes for a JSON
     * document, the capture renders it as base64 as well), a value of any other column is the
     * text of the value.
     *
     * @param source the schema of the column of the source
     * @param value  the value
     * @return the bytes of the value
     */
    public static byte[] toBytes(ColumnSchema source, Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (source != null && (source.isBinary() || ColumnSchema.JSON.equals(source.type()))) {
            String text = toText(value);
            try {
                return Base64.getDecoder().decode(text);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("illegal base64 value: '" + text + "'", e);
            }
        }
        return toText(value).getBytes(StandardCharsets.UTF_8);
    }
}
