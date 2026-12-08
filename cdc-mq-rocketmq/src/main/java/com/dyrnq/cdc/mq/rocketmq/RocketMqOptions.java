package com.dyrnq.cdc.mq.rocketmq;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the RocketMQ implementation.
 *
 * <p>They are read from the options namespace of the application
 * ({@code cdc.capture.mq.options.*} / {@code cdc.sink.mq.options.*}), the keys are the ones
 * below:
 * <ul>
 *     <li>{@code namesrv} — the name servers, comma separated (default {@code 127.0.0.1:9876})</li>
 *     <li>{@code producer-group} — the group of the producer (default {@code cdc-capture})</li>
 *     <li>{@code client-id} — the instance name of the client (default: the group)</li>
 *     <li>{@code send-timeout-ms} — the timeout of a send (default {@code 3000})</li>
 *     <li>{@code retry-times} — the retries of a failed send (default {@code 2})</li>
 *     <li>{@code topic-separator} — the character that replaces the dots of a topic name
 *     (default {@code -}, see {@link RocketMqTopics}); it has to be a character the broker
 *     accepts</li>
 *     <li>{@code consume-from-where} — {@code earliest} (default) or {@code latest}</li>
 *     <li>{@code consume-thread-min} / {@code consume-thread-max} — the threads of the consumer
 *     (default {@code 1} / {@code 1}; more than one thread breaks the order of the changes of a
 *     single row, see {@link RocketMqConsumer})</li>
 *     <li>{@code pull-batch-size} — the messages of a single pull (default {@code 32})</li>
 *     <li>{@code max-reconsume-times} — the retries of a failed message (default {@code 16})</li>
 *     <li>{@code sub-expression} — the tag filter of the subscription (default {@code *})</li>
 *     <li>{@code ack-timeout-ms} — how long the consumer waits for the sink to land a message
 *     before it asks the broker for a redelivery (default {@code 600000})</li>
 *     <li>{@code inbox-capacity} — the messages that wait for the sink at most (default
 *     {@code 10000})</li>
 *     <li>{@code namesrv-timeout-ms} — the timeout of the calls to the name server (default
 *     {@code 3000})</li>
 *     <li>{@code tls} — the connection to the broker is encrypted (default {@code false}); the
 *     broker has to be configured for it as well</li>
 *     <li>{@code acl-access-key} / {@code acl-secret-key} — the credentials of the ACL of the
 *     broker (default: none, the ACL is off)</li>
 *     <li>{@code acl-hook-class} — the class of the hook of the ACL (default
 *     {@code org.apache.rocketmq.acl.common.AclClientRPCHook}); the jar that holds it
 *     ({@code rocketmq-acl}) is not a dependency of this add-on, the deployment drops it into the
 *     {@code lib/} directory</li>
 * </ul>
 */
public class RocketMqOptions {

    /**
     * The default name servers.
     */
    public static final String DEFAULT_NAMESRV = "127.0.0.1:9876";

    private final SpiOptions options;

    /**
     * @param options the raw options of the implementation
     */
    public RocketMqOptions(SpiOptions options) {
        this.options = options == null ? SpiOptions.of(null) : options;
    }

    /**
     * @return the name servers, comma separated
     */
    public String namesrv() {
        return options.getAny(DEFAULT_NAMESRV, "namesrv", "name-server", "nameServer");
    }

    /**
     * @param defaultGroup the group to use when the option is not set
     * @return the group of the producer
     */
    public String producerGroup(String defaultGroup) {
        return options.getAny(defaultGroup, "producer-group", "producerGroup");
    }

    /**
     * @param defaultId the id to use when the option is not set
     * @return the instance name of the client
     */
    public String clientId(String defaultId) {
        return options.getAny(defaultId, "client-id", "clientId", "instance-name");
    }

    /**
     * @return the timeout of a send (milliseconds)
     */
    public int sendTimeoutMs() {
        return options.getInt("send-timeout-ms", 3000);
    }

    /**
     * @return the retries of a failed send
     */
    public int retryTimes() {
        return options.getInt("retry-times", 2);
    }

    /**
     * The character that replaces the dots of a topic name.
     *
     * <p>It is checked here, so that a separator the broker does not accept is refused when the
     * producer or the consumer is created, and not when the first message is sent.
     *
     * @return the character that replaces the dots of a topic name
     */
    public String topicSeparator() {
        String separator = options.getAny(RocketMqTopics.DEFAULT_SEPARATOR, "topic-separator", "topicSeparator");
        return RocketMqTopics.separator(separator);
    }

    /**
     * @return where the consumer starts when the group has no committed offset
     */
    public String consumeFromWhere() {
        return options.getAny("earliest", "consume-from-where", "consumeFromWhere");
    }

    /**
     * @return the minimum number of consume threads
     */
    public int consumeThreadMin() {
        return options.getInt("consume-thread-min", 1);
    }

    /**
     * @return the maximum number of consume threads
     *
     * <p>It is {@code 1} by default: the messages of a queue are delivered in the order they
     * were sent, but only when they are handed over to the sink one after the other.
     */
    public int consumeThreadMax() {
        return options.getInt("consume-thread-max", 1);
    }

    /**
     * @return the number of messages of a single pull
     */
    public int pullBatchSize() {
        return options.getInt("pull-batch-size", 32);
    }

    /**
     * @return the retries of a message that could not be processed
     */
    public int maxReconsumeTimes() {
        return options.getInt("max-reconsume-times", 16);
    }

    /**
     * @return the tag filter of the subscription
     */
    public String subExpression() {
        return options.getAny("*", "sub-expression", "subExpression");
    }

    /**
     * @return how long the consumer waits for the sink to land a message (milliseconds)
     */
    public long ackTimeoutMs() {
        return options.getLong("ack-timeout-ms", 600_000L);
    }

    /**
     * @return the number of messages that wait for the sink at most
     */
    public int inboxCapacity() {
        int capacity = options.getInt("inbox-capacity", 10_000);
        return capacity <= 0 ? 10_000 : capacity;
    }

    /**
     * @return the timeout of the calls to the name server (milliseconds)
     */
    public long namesrvTimeoutMs() {
        return options.getLong("namesrv-timeout-ms", 3000L);
    }

    /**
     * @return whether the connection to the broker is encrypted
     */
    public boolean tls() {
        return options.getBoolean("tls", false);
    }

    /**
     * @return the access key of the ACL, empty when the ACL is off
     */
    public String aclAccessKey() {
        return options.getAny("", "acl-access-key", "aclAccessKey");
    }

    /**
     * @return the secret key of the ACL, empty when the ACL is off
     */
    public String aclSecretKey() {
        return options.getAny("", "acl-secret-key", "aclSecretKey");
    }

    /**
     * @return the class of the hook of the ACL, empty when the default one is used
     */
    public String aclHookClass() {
        return options.getAny("", "acl-hook-class", "aclHookClass");
    }

    /**
     * The instance name of the client.
     *
     * <p>The broker keeps a registry of the clients, and a client that shows up with the id of a
     * client that is already there replaces it (the old one is kicked). The id of a client is
     * its address and its instance name, so two replicas of the same job on the same host would
     * fight over the same entry of that registry. The pid is therefore part of the name - the
     * same convention the client of RocketMQ uses for its own default.
     *
     * @param base the name without the pid
     * @return the instance name
     */
    public String instanceName(String base) {
        return base + "-" + ProcessHandle.current().pid();
    }
}
