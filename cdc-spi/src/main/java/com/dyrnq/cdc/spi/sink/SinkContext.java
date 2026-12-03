package com.dyrnq.cdc.spi.sink;

import java.util.Collections;
import java.util.List;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The context a landing implementation is created in.
 *
 * <p>It carries everything that is <b>not</b> implementation specific: the type of the
 * implementation, the consumer group, the subscribed topics and the options of the implementation.
 *
 * <p>The topics are in the <b>CDC topic space</b> ({@code flink.<db>.<table>}), not in the space
 * of the destination: an implementation that cannot use those names as they are (a physical table,
 * a schema, an index) maps them itself.
 *
 * <p>It also carries the {@link SkippedRecordHandler}: an implementation that drops a change on
 * purpose reports it, so that the change is written to the dead letter instead of being lost.
 */
public final class SinkContext {

    private final String type;

    private final String groupId;

    private final List<String> topics;

    private final String topicPattern;

    private final SpiOptions options;

    private final SkippedRecordHandler skipped;

    /**
     * @param type         the type of the implementation, e.g. {@code log}
     * @param groupId      the consumer group of the sink
     * @param topics       the explicitly subscribed topics; empty means "the ones that match the
     *                     pattern"
     * @param topicPattern the topic matching pattern, in the CDC topic space
     * @param options      the options of the implementation
     */
    public SinkContext(String type, String groupId, List<String> topics, String topicPattern, SpiOptions options) {
        this(type, groupId, topics, topicPattern, options, null);
    }

    /**
     * @param type         the type of the implementation, e.g. {@code log}
     * @param groupId      the consumer group of the sink
     * @param topics       the explicitly subscribed topics; empty means "the ones that match the
     *                     pattern"
     * @param topicPattern the topic matching pattern, in the CDC topic space
     * @param options      the options of the implementation
     * @param skipped      the report of the changes that the implementation drops on purpose; may
     *                     be {@code null}, when there is none
     */
    public SinkContext(
            String type,
            String groupId,
            List<String> topics,
            String topicPattern,
            SpiOptions options,
            SkippedRecordHandler skipped) {
        this.type = type;
        this.groupId = groupId == null ? "" : groupId;
        this.topics = topics == null ? List.of() : Collections.unmodifiableList(List.copyOf(topics));
        this.topicPattern = topicPattern == null ? "" : topicPattern;
        this.options = options == null ? SpiOptions.of(null) : options;
        this.skipped = skipped == null ? SkippedRecordHandler.NOOP : skipped;
    }

    /**
     * @return the type of the implementation
     */
    public String type() {
        return type;
    }

    /**
     * @return the consumer group of the sink
     */
    public String groupId() {
        return groupId;
    }

    /**
     * @return the explicitly subscribed topics; empty means "the ones that match the pattern"
     */
    public List<String> topics() {
        return topics;
    }

    /**
     * @return the topic matching pattern, in the CDC topic space
     */
    public String topicPattern() {
        return topicPattern;
    }

    /**
     * @return the options of the implementation
     */
    public SpiOptions options() {
        return options;
    }

    /**
     * The report of the changes that the implementation drops on purpose.
     *
     * @return the handler, never {@code null}: a landing that has no report gets a handler that
     *         does nothing
     */
    public SkippedRecordHandler skipped() {
        return skipped;
    }
}
