package com.dyrnq.cdc.sink.es;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Locale;
import java.util.Set;

/**
 * How a field of an index carries the value of a column.
 *
 * <p>Elasticsearch has no number of an arbitrary precision: the type of the field decides how
 * many digits of a value survive the write. This class carries that decision and it checks
 * whether a value survives it: a value that does not is <b>refused</b> by the landing instead of
 * being written with a loss.
 *
 * <p>The types that carry a number:
 *
 * <ul>
 *   <li>{@code long}: an integer of 64 bits, signed;</li>
 *   <li>{@code unsigned_long}: an integer of 64 bits, unsigned (Elasticsearch 7.10 and later);</li>
 *   <li>{@code scaled_float}: the value is multiplied by a scaling factor and rounded to an
 *       integer: the value is carried exactly when the cluster keeps the number that was
 *       written;</li>
 *   <li>{@code double} / {@code float}: a floating point number: the value is carried exactly
 *       when the cluster keeps the number that was written;</li>
 *   <li>{@code keyword} / {@code text}: the value is carried as a text: not a digit is lost, but
 *       the value is not a number any more.</li>
 * </ul>
 *
 * @param type          the type of Elasticsearch
 * @param scalingFactor the scaling factor of a scaled float, {@code null} for the other types
 */
public record EsField(String type, BigDecimal scalingFactor) {

    /**
     * The biggest integer a signed 64 bit integer carries: 2^63 - 1.
     */
    private static final BigDecimal LONG_MAX = BigDecimal.valueOf(Long.MAX_VALUE);

    /**
     * The smallest integer a signed 64 bit integer carries: -2^63.
     */
    private static final BigDecimal LONG_MIN = BigDecimal.valueOf(Long.MIN_VALUE);

    /**
     * The biggest integer an unsigned 64 bit integer carries: 2^64 - 1.
     */
    private static final BigDecimal UNSIGNED_LONG_MAX = new BigDecimal("18446744073709551615");

    /**
     * The types that carry the value as a text.
     */
    private static final Set<String> TEXT_TYPES =
            Set.of("keyword", "text", "constant_keyword", "wildcard", "match_only_text");

    /**
     * The types that carry a number.
     */
    private static final Set<String> NUMERIC_TYPES =
            Set.of("long", "unsigned_long", "integer", "short", "byte", "scaled_float", "double", "float");

    public EsField {
        type = type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * A field of the given type.
     *
     * @param type the type of Elasticsearch
     * @return the field
     */
    public static EsField of(String type) {
        return new EsField(type, null);
    }

    /**
     * A scaled float of the given scaling factor.
     *
     * @param factor the scaling factor
     * @return the field
     */
    public static EsField scaledFloat(BigDecimal factor) {
        return new EsField("scaled_float", factor);
    }

    /**
     * A field that carries its value as a text.
     *
     * @return the field
     */
    public static EsField text() {
        return new EsField("keyword", null);
    }

    /**
     * @return whether the field carries its value as a text
     */
    public boolean isText() {
        return TEXT_TYPES.contains(type);
    }

    /**
     * @return whether the field carries a number
     */
    public boolean isNumeric() {
        return NUMERIC_TYPES.contains(type);
    }

    /**
     * Whether the value is carried by the field without a loss.
     *
     * @param value the value
     * @return whether the value survives the write
     */
    public boolean carriesExactly(Object value) {
        return failure(value) == null;
    }

    /**
     * Why the value is not carried by the field without a loss.
     *
     * @param value the value
     * @return the reason, {@code null} when the value is carried without a loss
     */
    public String failure(Object value) {
        if (value == null) {
            return null;
        }
        if (isText() || !isNumeric()) {
            // a text carries every digit, and a type that is not a number (a date, an object)
            // carries what it is given
            return null;
        }
        BigDecimal number = number(value);
        if (number == null) {
            return "the value '" + value + "' is not a number";
        }
        switch (type) {
            case "long":
                if (!isInteger(number)) {
                    return "the value " + plain(number) + " is not an integer";
                }
                if (number.compareTo(LONG_MIN) < 0 || number.compareTo(LONG_MAX) > 0) {
                    return "the value " + plain(number) + " does not fit in a signed 64 bit integer";
                }
                return null;
            case "unsigned_long":
                if (!isInteger(number)) {
                    return "the value " + plain(number) + " is not an integer";
                }
                if (number.signum() < 0 || number.compareTo(UNSIGNED_LONG_MAX) > 0) {
                    return "the value " + plain(number) + " does not fit in an unsigned 64 bit integer";
                }
                return null;
            case "scaled_float":
                return scaledFailure(number);
            case "double":
                return doubleFailure(number);
            case "float":
                return floatFailure(number);
            default:
                // the other numeric types are narrower than the ones above: they are not used by
                // the mapping of this landing
                return null;
        }
    }

    /**
     * Why a value is not carried by a scaled float.
     *
     * <p>The cluster multiplies the value by the scaling factor in a floating point number and
     * keeps the integer it gets, then it divides that integer by the scaling factor to give the
     * value back. The value is carried when the number that comes back is the number that was
     * written; when the multiplication rounds, the cluster keeps another number and the value is
     * refused.
     *
     * @param number the value
     * @return the reason, {@code null} when the value is carried without a loss
     */
    private String scaledFailure(BigDecimal number) {
        if (scalingFactor == null || scalingFactor.signum() <= 0) {
            return "the field has no scaling factor";
        }
        BigDecimal scaled = number.multiply(scalingFactor);
        if (!isInteger(scaled)) {
            return "the value " + plain(number) + " has more decimals than the scale of the field ("
                    + plain(scalingFactor) + ")";
        }
        // the round trip of the cluster, step by step
        double product = number.doubleValue() * scalingFactor.doubleValue();
        long encoded = Math.round(product);
        double back = (double) encoded / scalingFactor.doubleValue();
        if (!Double.isFinite(back) || BigDecimal.valueOf(back).compareTo(number) != 0) {
            return "the value " + plain(number) + " cannot be carried by the field: the cluster keeps the number "
                    + plain(BigDecimal.valueOf(back));
        }
        return null;
    }

    /**
     * Why a value is not carried by a double.
     *
     * @param number the value
     * @return the reason, {@code null} when the value is carried without a loss
     */
    private static String doubleFailure(BigDecimal number) {
        double value = number.doubleValue();
        if (Double.isInfinite(value) || Double.isNaN(value)) {
            return "the value " + plain(number) + " is out of the range of a floating point number";
        }
        if (BigDecimal.valueOf(value).compareTo(number) != 0) {
            return "the value " + plain(number) + " does not fit in a floating point number without a loss";
        }
        return null;
    }

    /**
     * Why a value is not carried by a float.
     *
     * @param number the value
     * @return the reason, {@code null} when the value is carried without a loss
     */
    private static String floatFailure(BigDecimal number) {
        float value = (float) number.doubleValue();
        if (Float.isInfinite(value) || Float.isNaN(value)) {
            return "the value " + plain(number) + " is out of the range of a floating point number";
        }
        if (new BigDecimal(Float.toString(value)).compareTo(number) != 0) {
            return "the value " + plain(number) + " does not fit in a floating point number without a loss";
        }
        return null;
    }

    /**
     * The value as a number.
     *
     * @param value the value
     * @return the number, {@code null} when the value is not a number
     */
    private static BigDecimal number(Object value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof BigInteger integer) {
            return new BigDecimal(integer);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Float || value instanceof Double) {
            return BigDecimal.valueOf(((Number) value).doubleValue());
        }
        if (value instanceof CharSequence text) {
            try {
                return new BigDecimal(text.toString().trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    /**
     * Whether the number is an integer.
     *
     * @param number the number
     * @return whether the number holds no fraction
     */
    private static boolean isInteger(BigDecimal number) {
        return number.stripTrailingZeros().scale() <= 0;
    }

    /**
     * The number as a text, without the exponent notation.
     *
     * @param number the number
     * @return the text
     */
    private static String plain(BigDecimal number) {
        return number.toPlainString();
    }
}
