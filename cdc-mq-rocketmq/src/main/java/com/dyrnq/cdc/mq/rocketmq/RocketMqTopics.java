package com.dyrnq.cdc.mq.rocketmq;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/**
 * The mapping between the CDC topic names and the RocketMQ ones.
 *
 * <p>RocketMQ only accepts the topic names that match {@code [%|a-zA-Z0-9_-]+}, so the dots of
 * the CDC topic names ({@code flink.<db>.<table>}) are replaced by a separator
 * ({@code flink-<db>-<table>} with the default one):
 *
 * <pre>{@code
 * flink.demo.t_order  ->  flink-demo-t_order
 * flink.demo.ddl     ->  flink-demo-ddl
 * }</pre>
 *
 * <p><b>The mapping is injective</b>: replacing the dots is not enough, a database or a table whose
 * name holds the separator ends up on the topic of another table - {@code flink.demo.t-order} and
 * {@code flink.demo-t.order} would both become {@code flink-demo-t-order}, and the messages of the
 * two tables would be mixed in one physical topic. The separator and the characters the broker
 * does not accept are therefore <b>escaped</b> in the physical name:
 *
 * <pre>{@code
 * flink.demo.t-order  ->  flink-demo-t%Sorder
 * flink.demo.my order ->  flink-demo-my%20order
 * }</pre>
 *
 * <p>The escape is reversible: {@link #logical(String, String)} maps a physical name back to the
 * CDC one, so the topic of a consumed message is the exact one and a pattern of the CDC topic
 * space matches the physical names it has to match - and only those.
 *
 * <p>The names that hold neither the separator nor a character the broker does not accept are not
 * changed, so the topics of a deployment whose tables are named like that keep their name.
 *
 * <p>The logical name of a consumed message is not guessed from the physical one: it is rebuilt
 * from the {@code cdc.db} / {@code cdc.table} headers, so it is always exact.
 */
public final class RocketMqTopics {

    /**
     * The default separator between the parts of a topic name.
     */
    public static final String DEFAULT_SEPARATOR = "-";

    /**
     * The character that starts an escape sequence.
     */
    private static final char ESCAPE = '%';

    /**
     * The escape of the separator itself.
     *
     * <p>{@code S} is not a hexadecimal digit, so it cannot be taken for the escape of a character
     * ({@code %2D}).
     */
    private static final String SEPARATOR_ESCAPE = "%S";

    /**
     * The characters that are kept as they are in a physical name (the separator excepted: it is
     * always escaped, so that it cannot be taken for the dot that separates the parts).
     */
    private static final String ACCEPTED = "|a-zA-Z0-9_-";

    private RocketMqTopics() {}

    /**
     * Maps a CDC topic name to the RocketMQ one.
     *
     * <p>The dots become the separator, the separator and the characters the broker does not
     * accept are escaped, so that two different CDC topics never end up on the same physical
     * topic.
     *
     * @param cdcTopic  the topic name in the CDC topic space, e.g. {@code flink.demo.t_order}
     * @param separator the separator, {@code null} means the default one
     * @return the topic name on the broker
     */
    public static String physical(String cdcTopic, String separator) {
        if (cdcTopic == null || cdcTopic.isEmpty()) {
            throw new IllegalArgumentException("the topic must not be empty");
        }
        String sep = separatorOf(separator);
        StringBuilder out = new StringBuilder(cdcTopic.length() + 8);
        int i = 0;
        while (i < cdcTopic.length()) {
            char c = cdcTopic.charAt(i);
            if (c == '.') {
                // the dot separates the parts of the name
                out.append(sep);
                i++;
                continue;
            }
            if (cdcTopic.startsWith(sep, i)) {
                // the separator inside a part: it is escaped, so that it cannot be taken for
                // the dot that separates the parts
                out.append(SEPARATOR_ESCAPE);
                i += sep.length();
                continue;
            }
            if (c == ESCAPE) {
                out.append("%25");
                i++;
                continue;
            }
            int codePoint = cdcTopic.codePointAt(i);
            if (isAccepted(codePoint) && sep.indexOf(codePoint) < 0) {
                out.appendCodePoint(codePoint);
            } else {
                escape(out, codePoint);
            }
            i += Character.charCount(codePoint);
        }
        return out.toString();
    }

    /**
     * Maps a RocketMQ topic name back to the CDC one.
     *
     * <p>The mapping is the exact reverse of {@link #physical(String, String)}: the escapes are
     * decoded and the separator becomes the dot again. A name that was written by an older
     * version (no escape at all) is mapped the way it used to be, the separator simply becoming
     * a dot.
     *
     * @param physicalTopic the topic name on the broker
     * @param separator     the separator, {@code null} means the default one
     * @return the topic name in the CDC topic space
     */
    public static String logical(String physicalTopic, String separator) {
        if (physicalTopic == null || physicalTopic.isEmpty()) {
            return "";
        }
        String sep = separatorOf(separator);
        StringBuilder out = new StringBuilder(physicalTopic.length());
        int i = 0;
        while (i < physicalTopic.length()) {
            char c = physicalTopic.charAt(i);
            if (c == ESCAPE) {
                int end = endOfEscape(physicalTopic, i);
                if (end > i) {
                    if (physicalTopic.startsWith(SEPARATOR_ESCAPE, i)) {
                        out.append(sep);
                    } else {
                        out.append(decoded(physicalTopic, i, end));
                    }
                    i = end;
                    continue;
                }
                // not an escape (a name that was written by an older version): the character
                // is kept as it is
                out.append(c);
                i++;
                continue;
            }
            if (physicalTopic.startsWith(sep, i)) {
                out.append('.');
                i += sep.length();
                continue;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    /**
     * Whether a topic of the broker matches a pattern of the CDC topic space.
     *
     * <p>The pattern is matched against the name of the topic mapped back to the CDC topic space.
     * The mapping is exact, so the pattern matches the topics it names and only those: a pattern
     * that names a table whose name holds the separator does not match the topic of another table
     * that happens to have the same physical name.
     *
     * @param cdcPattern   the pattern, e.g. {@code ^flink\..*}
     * @param physicalTopic the topic name on the broker
     * @param separator    the separator, {@code null} means the default one
     * @return whether the topic matches
     */
    public static boolean matches(String cdcPattern, String physicalTopic, String separator) {
        if (cdcPattern == null || cdcPattern.isBlank()) {
            return true;
        }
        return Pattern.compile(cdcPattern)
                .matcher(logical(physicalTopic, separator))
                .matches();
    }

    /**
     * The separator of the physical names, checked.
     *
     * <p>The separator has to be a name the broker accepts, and it cannot be the character that
     * starts an escape sequence: the two would be mixed up.
     *
     * @param separator the separator, {@code null} means the default one
     * @return the separator
     */
    public static String separator(String separator) {
        return separatorOf(separator);
    }

    /**
     * Escapes a character that the broker does not accept: the bytes of its UTF-8 form, in
     * hexadecimal.
     *
     * @param out       the name that is built
     * @param codePoint the character
     */
    private static void escape(StringBuilder out, int codePoint) {
        byte[] bytes = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8);
        for (byte b : bytes) {
            out.append(ESCAPE);
            out.append(Character.toUpperCase(Character.forDigit((b >> 4) & 0xF, 16)));
            out.append(Character.toUpperCase(Character.forDigit(b & 0xF, 16)));
        }
    }

    /**
     * The end of the escape sequence that starts at the given position.
     *
     * @param topic the physical name
     * @param start the position of the escape character
     * @return the position after the escape, the position itself when there is no escape
     */
    private static int endOfEscape(String topic, int start) {
        if (start + 2 >= topic.length()) {
            return start;
        }
        if (topic.startsWith(SEPARATOR_ESCAPE, start)) {
            return start + SEPARATOR_ESCAPE.length();
        }
        if (!isHex(topic.charAt(start + 1)) || !isHex(topic.charAt(start + 2))) {
            return start;
        }
        // the bytes of one character are escaped one by one
        int end = start;
        while (end + 2 < topic.length()
                && topic.charAt(end) == ESCAPE
                && isHex(topic.charAt(end + 1))
                && isHex(topic.charAt(end + 2))) {
            end += 3;
        }
        return end;
    }

    /**
     * Decodes the escaped bytes of one character.
     *
     * @param topic the physical name
     * @param start the position of the first escape
     * @param end   the position after the last escape
     * @return the character
     */
    private static String decoded(String topic, int start, int end) {
        byte[] bytes = new byte[(end - start) / 3];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) Integer.parseInt(topic.substring(start + 1 + i * 3, start + 3 + i * 3), 16);
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static boolean isAccepted(int codePoint) {
        if (codePoint > 127) {
            return false;
        }
        char c = (char) codePoint;
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '-'
                || c == '|';
    }

    private static boolean isHex(char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    }

    private static String separatorOf(String separator) {
        String sep = separator == null || separator.isEmpty() ? DEFAULT_SEPARATOR : separator;
        for (int i = 0; i < sep.length(); i++) {
            char c = sep.charAt(i);
            if (c == ESCAPE || !isAccepted(c)) {
                throw new IllegalArgumentException("the topic separator must only hold the characters the broker"
                        + " accepts (" + ACCEPTED + "): " + separator);
            }
        }
        return sep;
    }
}
