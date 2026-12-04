package com.dyrnq.cdc.model;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Collection;

/**
 * The encoding of the key of a message: the identity of a row.
 *
 * <p>The key is the value of the primary key of the row (or the whole row when the table has no
 * primary key). It is the identity of the row in the destination: the id of the document of an
 * Elasticsearch index, the value of the technical key column of a JDBC table, the partition of a
 * Kafka topic. Two different rows must never have the same key.
 *
 * <p><b>A plain join of the values cannot do that.</b> The values of a composite key are joined
 * with a separator, and a value that holds the separator makes two different keys identical:
 * {@code ("x|y", "z")} and {@code ("x", "y|z")} both give {@code x|y|z}. A NULL and an empty text
 * are the same thing in such a join as well, and the type of a value is lost.
 *
 * <p>The encoding of this version is <b>length prefixed</b>: every value is written with its type
 * and its length, so the reader knows where the next value starts:
 *
 * <pre>
 * key  := "v2:" part*
 * part := type length ":" text
 * </pre>
 *
 * <p>{@code type} is one letter ({@code n} = NULL, {@code s} = text, {@code i} = integral,
 * {@code d} = exact decimal, {@code f} = floating point, {@code b} = boolean, {@code x} = binary),
 * {@code length} is the number of the bytes of {@code text} and {@code text} is the value itself.
 * The value of a NULL is empty ({@code n0:}), the value of an empty text is empty too
 * ({@code s0:}): the two are different keys.
 *
 * <p>The key is bounded: the id of a document of Elasticsearch is at most 512 bytes, and the
 * technical key column of a JDBC table is a {@code VARCHAR(512)}. A key that does not fit takes
 * the place of the digest of its encoding ({@code v2:h64:&lt;sha-256&gt;}), which is unambiguous
 * as well and always fits.
 */
public final class KeyEncoder {

    /**
     * The version of the encoding: it is the prefix of every key of this version.
     */
    public static final String VERSION = "v2";

    /**
     * The prefix of the keys of this version.
     */
    public static final String PREFIX = VERSION + ":";

    /**
     * The maximum size of a key, in bytes.
     *
     * <p>It is the limit of the id of a document of Elasticsearch (512 bytes), and it fits the
     * technical key column of a JDBC table ({@code VARCHAR(512)} characters: a key of 512 bytes
     * is at most 512 characters).
     */
    public static final int MAX_BYTES = 512;

    private static final String TYPE_NULL = "n";

    private static final String TYPE_TEXT = "s";

    private static final String TYPE_INTEGRAL = "i";

    private static final String TYPE_DECIMAL = "d";

    private static final String TYPE_FLOAT = "f";

    private static final String TYPE_BOOLEAN = "b";

    private static final String TYPE_BINARY = "x";

    private KeyEncoder() {}

    /**
     * Encodes the parts of a key.
     *
     * <p>The parts are the values of the primary key of the row, in the order of the key (or the
     * values of the whole row when the table has no primary key).
     *
     * @param parts the values of the key
     * @return the key of the row
     */
    public static String encode(Collection<?> parts) {
        StringBuilder body = new StringBuilder();
        for (Object part : parts) {
            body.append(part(part));
        }
        String key = PREFIX + body;
        if (size(key) <= MAX_BYTES) {
            return key;
        }
        // The key does not fit: the digest of the encoding takes its place. It is unambiguous as
        // well, and it always fits.
        return PREFIX + "h64:" + digest(body.toString());
    }

    /**
     * Encodes one value of a key.
     *
     * @param value the value
     * @return the type of the value, its length and the value itself
     */
    private static String part(Object value) {
        if (value == null) {
            // A NULL is not an empty text: the two have different keys
            return TYPE_NULL + "0:";
        }
        String text = text(value);
        return type(value) + size(text) + ":" + text;
    }

    /**
     * The type of a value.
     *
     * @param value the value
     * @return the letter of the type
     */
    private static String type(Object value) {
        if (value instanceof Boolean) {
            return TYPE_BOOLEAN;
        }
        if (value instanceof BigDecimal) {
            return TYPE_DECIMAL;
        }
        if (value instanceof Float || value instanceof Double) {
            return TYPE_FLOAT;
        }
        if (value instanceof Number) {
            // the integral numbers (an integer, a long, a big integer)
            return TYPE_INTEGRAL;
        }
        if (value instanceof byte[]) {
            return TYPE_BINARY;
        }
        return TYPE_TEXT;
    }

    /**
     * The text of a value: the form the capture publishes it in.
     *
     * @param value the value
     * @return the text of the value
     */
    private static String text(Object value) {
        if (value instanceof byte[] bytes) {
            // the bytes of a binary value are a base64 text, as they are in the body
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (value instanceof BigDecimal decimal) {
            // an exact decimal, never in scientific notation
            return decimal.toPlainString();
        }
        return String.valueOf(value);
    }

    /**
     * The size of a text, in bytes.
     *
     * @param text the text
     * @return the number of the bytes of the text
     */
    private static int size(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * The digest of the encoding of a key.
     *
     * @param body the encoding of the values of the key
     * @return the digest, as a hexadecimal text
     */
    private static String digest(String body) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(body.getBytes(StandardCharsets.UTF_8));
            StringBuilder out = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                out.append(Character.forDigit((b >> 4) & 0xF, 16));
                out.append(Character.forDigit(b & 0xF, 16));
            }
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 is part of every runtime
            throw new IllegalStateException("The digest of the key cannot be computed", e);
        }
    }
}
