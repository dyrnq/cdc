package com.dyrnq.cdc.spi.mq;

import java.util.Collections;
import java.util.List;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The context an MQ implementation is created in.
 *
 * <p>It carries everything that is <b>not</b> implementation specific: the type of the
 * implementation, the environment (it decides the topic naming), the consumer group, the
 * subscribed topics and the options of the implementation.
 *
 * <p>The topics and the pattern are in the <b>CDC topic space</b> ({@code flink.<db>.<table>}),
 * not in the space of the broker: an implementation that cannot use those names as they are
 * (RocketMQ only accepts {@code [%|a-zA-Z0-9_-]+}) maps them itself.
 */
public final class MqContext {

    private final String type;

    private final Env env;

    private final String groupId;

    private final List<String> topics;

    private final String topicPattern;

    private final SpiOptions options;

    /**
     * @param type         the type of the implementation, e.g. {@code kafka}
     * @param env          the environment, it decides the topic naming
     * @param groupId      the consumer group; the empty string when the implementation has no
     *                     group (the producer side)
     * @param topics       the explicitly subscribed topics; empty means "the ones that match the
     *                     pattern"
     * @param topicPattern the topic matching pattern, in the CDC topic space
     * @param options      the options of the implementation
     */
    public MqContext(
            String type, Env env, String groupId, List<String> topics, String topicPattern, SpiOptions options) {
        this.type = type;
        this.env = env == null ? Env.PROD : env;
        this.groupId = groupId == null ? "" : groupId;
        this.topics = topics == null ? List.of() : Collections.unmodifiableList(List.copyOf(topics));
        this.topicPattern = topicPattern == null ? "" : topicPattern;
        this.options = options == null ? SpiOptions.of(null) : options;
    }

    /**
     * @return the type of the implementation
     */
    public String type() {
        return type;
    }

    /**
     * @return the environment
     */
    public Env env() {
        return env;
    }

    /**
     * @return the consumer group; the empty string when the implementation has no group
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
}
