package com.dyrnq.cdc.mq.rocketmq;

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
 * <p>The mapping is not injective: two CDC topics whose names only differ in the places where a
 * dot stands for the separator would end up on the same physical topic. A database or a table
 * whose name contains the separator therefore has to be avoided.
 *
 * <p>The logical name of a consumed message is not guessed from the physical one: it is rebuilt
 * from the {@code cdc.db} / {@code cdc.table} headers, so it is always exact.
 */
public final class RocketMqTopics {

    /**
     * The default separator between the parts of a topic name.
     */
    public static final String DEFAULT_SEPARATOR = "-";

    private RocketMqTopics() {}

    /**
     * Maps a CDC topic name to the RocketMQ one.
     *
     * @param cdcTopic  the topic name in the CDC topic space, e.g. {@code flink.demo.t_order}
     * @param separator the separator, {@code null} means the default one
     * @return the topic name on the broker
     */
    public static String physical(String cdcTopic, String separator) {
        if (cdcTopic == null || cdcTopic.isEmpty()) {
            throw new IllegalArgumentException("the topic must not be empty");
        }
        return cdcTopic.replace(".", separatorOf(separator));
    }

    /**
     * Maps a RocketMQ topic name back to the CDC one.
     *
     * <p>The mapping is lossy (see the class comment), so it is only used to match a topic
     * against a pattern; the exact name of a consumed message comes from its headers.
     *
     * @param physicalTopic the topic name on the broker
     * @param separator     the separator, {@code null} means the default one
     * @return the topic name in the CDC topic space
     */
    public static String logical(String physicalTopic, String separator) {
        if (physicalTopic == null || physicalTopic.isEmpty()) {
            return "";
        }
        return physicalTopic.replace(separatorOf(separator), ".");
    }

    /**
     * Whether a topic of the broker matches a pattern of the CDC topic space.
     *
     * <p>The pattern is matched twice: against the name of the topic mapped back to the CDC
     * topic space, and against the name of the topic with the pattern translated into the naming
     * of the broker. The second one is what makes a pattern like {@code ^flink\.mydb\..*} work
     * even when the name of a table holds the separator.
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
        String sep = separatorOf(separator);
        if (Pattern.compile(cdcPattern).matcher(logical(physicalTopic, sep)).matches()) {
            return true;
        }
        // The pattern translated into the naming of the broker: an escaped dot stands for the
        // separator, every other character of the pattern keeps its meaning
        String translated = cdcPattern.replace("\\.", Pattern.quote(sep));
        return Pattern.compile(translated).matcher(physicalTopic).matches();
    }

    private static String separatorOf(String separator) {
        return separator == null || separator.isEmpty() ? DEFAULT_SEPARATOR : separator;
    }
}
