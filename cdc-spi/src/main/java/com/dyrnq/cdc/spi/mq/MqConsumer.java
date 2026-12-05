package com.dyrnq.cdc.spi.mq;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Message consumer SPI.
 *
 * <p>The consumption offset is managed by the implementation itself (a group offset for
 * Kafka, the pending list of a consumer group for the Redis Streams).
 */
public interface MqConsumer extends AutoCloseable {

    /**
     * Subscribe to topics.
     *
     * @param topics the topics to subscribe to
     * @throws Exception if the subscription fails
     */
    void subscribe(Collection<String> topics) throws Exception;

    /**
     * Subscribe to topics by regular expression.
     *
     * <p>Not supported by default, the caller should fall back to
     * {@link #subscribe(Collection)}.
     *
     * @param pattern the topic regular expression
     * @throws Exception if the subscription fails
     */
    default void subscribeByPattern(String pattern) throws Exception {
        throw new UnsupportedOperationException(
                "This implementation does not support subscribing by regular expression: " + pattern);
    }

    /**
     * Poll a batch of messages. An empty list is returned when no message is fetched
     * before the timeout.
     *
     * @param timeout the maximum wait time
     * @return the list of messages
     * @throws Exception if the polling fails
     */
    List<MqMessage> poll(Duration timeout) throws Exception;

    /**
     * Commit the consumption offset.
     *
     * <p>The sink calls it once the batch it polled has been processed: the offset is only
     * advanced past a message that has been landed, so a crash in between replays the batch
     * (at-least-once) instead of losing it.
     *
     * @throws Exception if the commit fails
     */
    void commit() throws Exception;

    /**
     * Refresh the subscription: pick up the topics that appeared since the last call.
     *
     * <p>Some brokers have no server side subscription by pattern, so the implementation
     * resolves the topics itself (Redis Streams reads the registry of the topics, RocketMQ asks
     * the name server). The sink calls it periodically, so that the topics created while it runs are
     * consumed as well.
     *
     * @throws Exception if the refresh fails
     */
    default void refresh() throws Exception {
        // An implementation with a server side subscription has nothing to do
    }

    /**
     * Maintain the subscription: hand over the messages that a consumer that died left behind.
     *
     * <p>The sink calls it periodically, whatever the way the topics were subscribed: a deployment
     * that subscribes to its topics one by one has no topic to discover, but the messages that a
     * consumer that died left behind still have to be handed over to somebody. An implementation
     * that hands them over when the subscription is refreshed ({@link #refresh()}) must do it
     * here too, or the messages of a dead consumer stay in the pending list for ever.
     *
     * <p>An implementation that has nothing to maintain does nothing.
     *
     * @throws Exception if the maintenance fails
     */
    default void maintain() throws Exception {
        // An implementation that has nothing to maintain does nothing
    }

    /**
     * The offsets already committed by this consumer group.
     *
     * <p>Used for operational display; an implementation that does not expose them returns an
     * empty map.
     *
     * <p><b>Not every broker has an offset</b>: the Redis Streams have neither a partition nor an
     * offset, their position is the id of the last acknowledged entry (see
     * {@link #committedPositions()}). An implementation without offsets returns an empty map
     * instead of something that looks like an offset.
     *
     * @return topic -&gt; partition -&gt; offset
     * @throws Exception if the offsets cannot be read
     */
    default Map<String, Map<String, Long>> committedOffsets() throws Exception {
        return Map.of();
    }

    /**
     * The positions this consumer group committed.
     *
     * <p>The position is the real marker of the progress of a group, and it is not the same thing
     * as an offset: the Redis Streams have no offset at all, their position is the id of the last
     * acknowledged entry ({@code 1700000000000-0}).
     *
     * <p>The format is the one of the implementation: the id of the entry for the Redis Streams,
     * {@code partition:offset} for Kafka, {@code queueId:offset} for RocketMQ.
     *
     * <p>Used for operational display; an implementation that does not expose its positions
     * returns an empty map.
     *
     * @return topic -&gt; position
     * @throws Exception if the positions cannot be read
     */
    default Map<String, String> committedPositions() throws Exception {
        return Map.of();
    }

    /**
     * The messages that were delivered but not acknowledged yet.
     *
     * <p>They are the messages of a batch that is being processed (or of a consumer that died):
     * they are delivered again when the batch is not acknowledged, so their number is the size of
     * the window that a crash would replay.
     *
     * <p>Used for operational display; an implementation that does not expose them returns an
     * empty map.
     *
     * @return topic -&gt; the number of the messages
     * @throws Exception if the numbers cannot be read
     */
    default Map<String, Long> pendingMessages() throws Exception {
        return Map.of();
    }

    /**
     * The set of currently subscribed topics.
     *
     * <p>Used for operational display; an implementation may return an empty collection
     * to mean "not exposed".
     *
     * @return the set of topics
     */
    default Collection<String> subscribedTopics() {
        return List.of();
    }

    @Override
    void close() throws Exception;
}
