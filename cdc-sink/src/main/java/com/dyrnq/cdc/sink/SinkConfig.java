package com.dyrnq.cdc.sink;

import java.util.ArrayList;
import java.util.List;
import org.noear.solon.annotation.BindProps;
import org.noear.solon.annotation.Configuration;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SkippedRecordHandler;

/**
 * Configuration of the sink side.
 *
 * <p>Bound with prefix {@code cdc.sink}; it can be written either in {@code app.yml} on the classpath
 * or overridden with command-line arguments.
 */
@Configuration
@BindProps(prefix = "cdc.sink")
public class SinkConfig {

    /**
     * MQ related configuration.
     *
     * <p>Only the options that are the same for every implementation are bound here; the options
     * of an implementation are read from the namespace {@code cdc.sink.mq.options}, so that every
     * implementation can have its own keys (see {@link #toMqContext}).
     */
    @Configuration
    @BindProps(prefix = "cdc.sink.mq")
    public static class Mq {

        /**
         * The key of the type of the message queue in the configuration: the guidance of a
         * missing type names it, so that the operator knows what to set.
         */
        public static final String TYPE_KEY = "cdc.sink.mq.type";

        /**
         * The implementation of the message queue: {@code kafka}, {@code redis} or any other
         * implementation of the Java SPI ({@code rocketmq}, ...).
         *
         * <p>No implementation is built in: they are all add-on jars, they have to be put into the
         * {@code lib/} directory of the sink. The type is therefore required.
         */
        public String type = "";

        /**
         * Consumer group id; <b>multiple replicas of the same consumer group are the sink's horizontal concurrency</b>.
         */
        public String groupId = "cdc-sink";

        /**
         * Environment, determines the topic naming: {@code PROD} / {@code TEST}.
         */
        public String env = "PROD";

        /**
         * Explicitly subscribed topic list; when empty, topics are matched by {@link #topicPattern}.
         */
        public List<String> topics = new ArrayList<>();

        /**
         * Topic matching rule (takes effect when {@link #topics} is empty).
         */
        public String topicPattern = "^flink\\..*";
    }

    /**
     * The landing (the destination) related configuration.
     *
     * <p>Only the type is bound here; the options of an implementation are read from the namespace
     * {@code cdc.sink.sink.options}, so that every implementation can have its own keys (see
     * {@link #toSinkContext}).
     */
    @Configuration
    @BindProps(prefix = "cdc.sink.sink")
    public static class Sink {

        /**
         * The implementation of the landing: {@code log} (the changes are written to the log) or
         * any other implementation of the Java SPI ({@code es}, {@code jdbc}, ...).
         *
         * <p>The implementations other than the built-in one are add-on jars: they have to be put
         * into the {@code lib/} directory of the sink.
         */
        public String type = "log";
    }

    /**
     * MQ related configuration.
     */
    public Mq mq = new Mq();

    /**
     * Landing related configuration.
     */
    public Sink sink = new Sink();

    /**
     * Poll timeout (milliseconds).
     */
    public long pollTimeoutMs = 1000L;

    /**
     * Retry backoff after a processing failure (milliseconds).
     */
    public long retryBackoffMs = 1000L;

    /**
     * How often the progress of the sink is written to the log (milliseconds), {@code 0} switches
     * the progress log off.
     *
     * <p>The progress line tells an operator that the sink is alive and how far it has come:
     * the number of the polled and of the landed messages, the number of the commits, the number
     * of the failures and the topic of the last batch. Without it a sink that is idle (no traffic
     * on the source) and a sink that is stuck look the same in the log.
     */
    public long progressLogIntervalMs = 60_000L;

    /**
     * What to do with a message that cannot be decoded (a <b>poison message</b>).
     *
     * <p>Such a message is broken for good: retrying it never succeeds, so it must not be retried
     * in place — that would block the partition for ever. The policy decides what happens to it:
     *
     * <ul>
     *     <li>{@code skip} (the default): the message is logged, counted and skipped, the rest of
     *     the batch is landed and the offset is committed, so that the partition moves on. The
     *     message is written to the dead letter, so that it is not lost;</li>
     *     <li>{@code block}: the batch fails and is retried in place, the partition waits for an
     *     operator (nothing is lost, but the sink does not move on either).</li>
     * </ul>
     */
    public String poisonPolicy = "skip";

    /**
     * The directory of the dead letter: a message that cannot be decoded is written there, so
     * that it is not lost when the sink skips it. Empty -> the message is only logged and counted.
     */
    public String deadLetterDir = "./data/dead-letter";

    /**
     * What to do with a change that cannot be landed (a landing that fails for good).
     *
     * <p>Such a change is broken for good: retrying it fails in the same way, so the sink must
     * not retry it for ever — that would block the partition (and with it the whole consumer
     * group) for ever. The policy decides what happens to it:
     *
     * <ul>
     *     <li>{@code block} (the default): the batch is retried in place, the partition waits for
     *     an operator. Nothing is lost, but the sink does not move on either;</li>
     *     <li>{@code skip}: the change is written to the dead letter and skipped, the rest of the
     *     batch is landed and the offset is committed, so that the partition moves on. The change
     *     is not lost: it is in the dead letter.</li>
     * </ul>
     *
     * <p>Only a landing that can tell a permanent failure from a transient one can tell the two
     * apart: a failure that is transient (the destination is down) is always retried, whatever the
     * policy is.
     */
    public String landingPolicy = "block";

    /**
     * Replica identifier, used only to tell replicas apart in logs; when unset the process ID is used.
     */
    public String instanceId = "";

    /**
     * Converts to the context of the MQ implementation.
     *
     * <p>The options of the implementation are read from the namespace
     * {@code cdc.sink.mq.options.*}; every implementation only reads the keys it knows.
     *
     * @param options the options of the implementation
     * @return the context of the consumer
     */
    public MqContext toMqContext(SpiOptions options) {
        return new MqContext(
                mq.type,
                Env.parse(mq.env),
                mq.groupId,
                mq.topics == null ? List.of() : new ArrayList<>(mq.topics),
                mq.topicPattern,
                options);
    }

    /**
     * Converts to the context of the landing implementation.
     *
     * <p>The options of the implementation are read from the namespace
     * {@code cdc.sink.sink.options.*}; every implementation only reads the keys it knows.
     *
     * @param options the options of the implementation
     * @return the context of the landing
     */
    public SinkContext toSinkContext(SpiOptions options) {
        return toSinkContext(options, null);
    }

    /**
     * Converts to the context of the landing implementation.
     *
     * <p>The options of the implementation are read from the namespace
     * {@code cdc.sink.sink.options.*}; every implementation only reads the keys it knows.
     *
     * @param options the options of the implementation
     * @param skipped the report of the changes that the implementation drops on purpose, may be
     *                 {@code null}
     * @return the context of the landing
     */
    public SinkContext toSinkContext(SpiOptions options, SkippedRecordHandler skipped) {
        return new SinkContext(
                sink.type,
                mq.groupId,
                mq.topics == null ? List.of() : new ArrayList<>(mq.topics),
                mq.topicPattern,
                options,
                skipped);
    }
}
