package com.dyrnq.cdc.mq.rocketmq;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.impl.FindBrokerResult;
import org.apache.rocketmq.client.impl.consumer.RebalanceImpl;
import org.apache.rocketmq.client.impl.factory.MQClientInstance;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.body.TopicList;
import org.apache.rocketmq.remoting.protocol.header.QueryConsumerOffsetRequestHeader;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.TopicNaming;
import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * RocketMQ consumer implementation.
 *
 * <p><b>At least once</b>: the listener hands the messages over to the sink and waits for them to
 * be landed; only then it reports the consumption as successful, so the broker does not advance
 * the offset of a message that has not been processed. A crash in between replays the batch.
 *
 * <p><b>The order of the changes of a single row</b>: the producer puts the messages of the same
 * key into the same queue and a queue is consumed in the order it was written. The listener uses
 * a single consume thread ({@code consume-thread-max=1} by default) so that the batches are
 * handed over to the sink one after the other — with more threads two batches of the same queue
 * could be processed at the same time and their order would be lost.
 *
 * <p><b>The topics that appear while the sink runs</b>: RocketMQ has no subscription by pattern,
 * so the topics are resolved from the name server; {@link #refresh()} picks up the ones that were
 * created after the start.
 */
public class RocketMqConsumer implements MqConsumer {

    private static final Logger LOG = Logger.getLogger(RocketMqConsumer.class.getName());

    /**
     * The number of the deliveries, it tells the newest delivery of a message from the older ones.
     */
    private static final AtomicLong DELIVERIES = new AtomicLong();

    /**
     * The properties the broker adds to a message; they are not part of the headers of the
     * message.
     */
    private static final Set<String> SYSTEM_PROPERTIES = Set.of(
            "KEYS",
            "TAGS",
            "WAIT",
            "DELAY",
            "RETRY_TOPIC",
            "REAL_TOPIC",
            "TRAN_MSG",
            "PGROUP",
            "MIN_OFFSET",
            "MAX_OFFSET",
            "TRACE_ON",
            "UNIQ_KEY",
            "CLUSTER",
            "MSG_REGION",
            "CONSUME_START_TIME",
            "PROPERTY_START_TIME",
            "TRAN_PREPARED_QUEUE_OFFSET",
            "ORIGIN_MESSAGE_ID",
            "INSTANCE_ID",
            "CORRECTION_FLAG",
            "RECONSUME_TIME");

    private final DefaultMQPushConsumer consumer;

    private final RocketMqOptions options;

    private final String groupId;

    private final String separator;

    private final Env env;

    /**
     * The messages that wait for the sink; it is bounded, so a slow sink stops the consumption
     * instead of filling the heap.
     */
    private final BlockingQueue<Slot> inbox;

    /**
     * The messages that the sink has polled but not committed yet.
     */
    private final List<Slot> delivered = new ArrayList<>();

    /**
     * The subscribed topics: the name on the broker -&gt; the name in the CDC topic space.
     */
    private final Map<String, String> subscribed = new LinkedHashMap<>();

    private final AtomicBoolean started = new AtomicBoolean();

    /**
     * The pattern of the last subscription, it is used by {@link #refresh()}.
     */
    private volatile String pattern;

    private volatile boolean closed;

    /**
     * @param options the options of the implementation
     * @param context the context of the consumer
     */
    public RocketMqConsumer(RocketMqOptions options, MqContext context) {
        this.options = options;
        this.groupId = context.groupId() == null || context.groupId().isBlank() ? "cdc-sink" : context.groupId();
        this.separator = options.topicSeparator();
        this.env = context.env();
        this.inbox = new LinkedBlockingQueue<>(options.inboxCapacity());
        this.consumer = buildConsumer(options, this.groupId);
        this.consumer.registerMessageListener(new Listener());
        LOG.info("the RocketMQ consumer is created: nameServer=" + options.namesrv()
                + " group=" + this.groupId
                + " tls=" + options.tls()
                + " consumeFromWhere=" + options.consumeFromWhere()
                + " subExpression=" + options.subExpression());
    }

    /**
     * Assemble the consumer from the configuration.
     *
     * @param options the options of the implementation
     * @param groupId the consumer group
     * @return the consumer (not started yet)
     */
    public static DefaultMQPushConsumer buildConsumer(RocketMqOptions options, String groupId) {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(groupId, RocketMqAcl.build(options));
        consumer.setNamesrvAddr(options.namesrv());
        // The instance name has to differ from the one of the other groups: the client shares
        // the offset table of an instance, and the table is not keyed by the group. The pid is
        // part of it, so that the replicas of a job on the same host do not replace each other
        // in the registry of the broker.
        consumer.setInstanceName(options.instanceName(options.clientId("cdc-sink") + "-" + groupId));
        consumer.setUseTLS(options.tls());
        consumer.setConsumeFromWhere(
                "latest".equalsIgnoreCase(options.consumeFromWhere())
                        ? ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET
                        : ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeThreadMin(options.consumeThreadMin());
        consumer.setConsumeThreadMax(options.consumeThreadMax());
        consumer.setPullBatchSize(options.pullBatchSize());
        consumer.setMaxReconsumeTimes(options.maxReconsumeTimes());
        return consumer;
    }

    @Override
    public void subscribe(Collection<String> topics) throws Exception {
        ensureStarted();
        for (String topic : topics) {
            if (topic == null || topic.isBlank()) {
                continue;
            }
            subscribePhysical(RocketMqTopics.physical(topic, separator), topic);
        }
    }

    @Override
    public void subscribeByPattern(String pattern) throws Exception {
        this.pattern = pattern;
        ensureStarted();
        for (String physical : topicsOfNameServer()) {
            if (RocketMqTopics.matches(pattern, physical, separator)) {
                subscribePhysical(physical, RocketMqTopics.logical(physical, separator));
            }
        }
    }

    @Override
    public void refresh() throws Exception {
        String current = this.pattern;
        if (current == null || current.isBlank()) {
            return;
        }
        ensureStarted();
        for (String physical : topicsOfNameServer()) {
            if (subscribed.containsKey(physical)) {
                continue;
            }
            if (RocketMqTopics.matches(current, physical, separator)) {
                subscribePhysical(physical, RocketMqTopics.logical(physical, separator));
            }
        }
    }

    @Override
    public List<MqMessage> poll(Duration timeout) throws Exception {
        long wait = timeout == null ? 1000L : Math.max(0L, timeout.toMillis());
        List<MqMessage> out = new ArrayList<>();
        Slot slot = inbox.poll(wait, TimeUnit.MILLISECONDS);
        if (slot == null) {
            return out;
        }
        out.add(slot.message());
        remember(slot);
        Slot more;
        while ((more = inbox.poll()) != null) {
            out.add(more.message());
            remember(more);
        }
        return out;
    }

    @Override
    public void commit() {
        List<Slot> batch;
        synchronized (delivered) {
            batch = new ArrayList<>(delivered);
            delivered.clear();
        }
        for (Slot slot : batch) {
            slot.ack();
        }
    }

    @Override
    public Map<String, Map<String, Long>> committedOffsets() {
        Map<String, Map<String, Long>> out = new LinkedHashMap<>();
        try {
            MQClientInstance factory = consumer.getDefaultMQPushConsumerImpl().getmQClientFactory();
            if (factory == null) {
                return out;
            }
            RebalanceImpl rebalance = consumer.getDefaultMQPushConsumerImpl().getRebalanceImpl();
            out = offsetsOf(
                    new ArrayList<>(rebalance.getProcessQueueTable().keySet()),
                    separator,
                    queue -> queryOffset(factory, queue));
        } catch (Exception e) {
            LOG.log(Level.WARNING, "failed to read the committed offsets: " + e.getMessage(), e);
        }
        return out;
    }

    /**
     * The offsets the broker committed, per topic and per queue.
     *
     * <p><b>A queue whose offset the broker does not know is skipped</b>: the broker does not know
     * the offset of a queue the group has just started on (it writes the offsets of a group every
     * few seconds). Such a queue must not hide the offsets of the other ones — the progress of the
     * consumer group has to stay readable.
     *
     * @param queues    the queues of the consumer
     * @param separator the separator of the topic names on the broker
     * @param query     reads the offset of a queue from the broker
     * @return the topic (in the CDC topic space) -&gt; the queue -&gt; the offset
     */
    static Map<String, Map<String, Long>> offsetsOf(List<MessageQueue> queues, String separator, OffsetQuery query) {
        Map<String, Map<String, Long>> out = new LinkedHashMap<>();
        for (MessageQueue queue : queues) {
            Long offset;
            try {
                offset = query.offsetOf(queue);
            } catch (Exception e) {
                // The broker does not know the offset of this queue yet: the offsets of the
                // other queues are still worth reporting.
                LOG.log(
                        Level.FINE,
                        "the broker does not know the offset of " + queue.getTopic() + ": " + e.getMessage());
                continue;
            }
            if (offset == null) {
                continue;
            }
            Map<String, Long> offsets = out.computeIfAbsent(
                    RocketMqTopics.logical(queue.getTopic(), separator), k -> new LinkedHashMap<String, Long>());
            offsets.put(String.valueOf(queue.getQueueId()), offset);
        }
        return out;
    }

    /**
     * The positions the consumer group committed.
     *
     * <p>The format is the one of RocketMQ: {@code queueId:offset}.
     *
     * @return topic -&gt; position
     */
    @Override
    public Map<String, String> committedPositions() {
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Long>> e : committedOffsets().entrySet()) {
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Long> queue : e.getValue().entrySet()) {
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(queue.getKey()).append(':').append(queue.getValue());
            }
            out.put(e.getKey(), sb.toString());
        }
        return out;
    }

    /**
     * The messages that the sink polled but did not commit yet.
     *
     * <p>They are waiting for the landing (or for the acknowledgement of the broker): a crash
     * would deliver them again.
     *
     * @return topic -&gt; the number of the messages
     */
    @Override
    public Map<String, Long> pendingMessages() {
        Map<String, Long> out = new LinkedHashMap<>();
        synchronized (delivered) {
            for (Slot slot : delivered) {
                out.merge(slot.message().getTopic(), 1L, Long::sum);
            }
        }
        return out;
    }

    @Override
    public Collection<String> subscribedTopics() {
        // The name of a topic is mapped back from the one of the broker, which is lossy when the
        // name of a database or of a table holds the separator; the exact name of a message is
        // always rebuilt from its headers
        synchronized (subscribed) {
            return new ArrayList<>(subscribed.values());
        }
    }

    @Override
    public void close() {
        this.closed = true;
        // The messages that wait for the sink are released, so that the consume thread can exit
        // at once; they are not acknowledged, so the broker delivers them again
        Slot slot;
        while ((slot = inbox.poll()) != null) {
            slot.fail();
        }
        synchronized (delivered) {
            for (Slot s : delivered) {
                s.fail();
            }
            delivered.clear();
        }
        try {
            consumer.shutdown();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "failed to shut the RocketMQ consumer down: " + e.getMessage(), e);
        }
    }

    /**
     * @return the underlying consumer, for tests
     */
    public DefaultMQPushConsumer rawConsumer() {
        return consumer;
    }

    /**
     * Remembers a message that the sink polled.
     *
     * <p><b>Only the newest delivery of a message is kept</b>: when the landing is slower than
     * {@code ack-timeout-ms}, the broker delivers the message again, and the list of the
     * delivered messages would grow with every redelivery (a message that is delivered a hundred
     * times would have a hundred slots). The older delivery is removed and expired: its listener
     * must not wait for a landing that belongs to the newer one, and the sink must not
     * acknowledge it later (the broker is going to deliver the message again).
     *
     * @param slot the message that was polled
     */
    private void remember(Slot slot) {
        synchronized (delivered) {
            rememberNewest(delivered, slot);
        }
    }

    /**
     * Keeps only the newest delivery of a message.
     *
     * <p>The older delivery of a message is removed and expired: its listener must not wait for a
     * landing that belongs to the newer one, and the sink must not acknowledge it later (the
     * broker is going to deliver the message again).
     *
     * @param delivered the messages that the sink polled and did not commit yet
     * @param slot      the message that was polled
     */
    static void rememberNewest(List<Slot> delivered, Slot slot) {
        for (int i = delivered.size() - 1; i >= 0; i--) {
            Slot previous = delivered.get(i);
            if (!previous.msgId().equals(slot.msgId())) {
                continue;
            }
            if (previous.sequence() > slot.sequence()) {
                // the newer delivery was polled first: it stays, this one is the older one
                slot.expire();
                return;
            }
            delivered.remove(i);
            previous.expire();
        }
        delivered.add(slot);
    }

    /**
     * Ends a delivery that the sink did not land in time.
     *
     * <p>The slot is removed from the delivered messages: the broker is going to deliver the
     * message again, so the sink must not acknowledge it later.
     *
     * @param slot the message that was not landed in time
     */
    private void expire(Slot slot) {
        synchronized (delivered) {
            delivered.remove(slot);
        }
        slot.expire();
    }

    private void subscribePhysical(String physical, String cdcTopic) {
        synchronized (subscribed) {
            if (subscribed.containsKey(physical)) {
                return;
            }
            try {
                consumer.subscribe(physical, options.subExpression());
            } catch (MQClientException e) {
                throw new IllegalStateException("failed to subscribe to " + physical + ": " + e.getMessage(), e);
            }
            subscribed.put(physical, cdcTopic);
            LOG.info("subscribed to " + cdcTopic + " (" + physical + ")");
        }
    }

    private void ensureStarted() {
        if (started.compareAndSet(false, true)) {
            try {
                consumer.start();
            } catch (MQClientException e) {
                started.set(false);
                throw new IllegalStateException("failed to start the RocketMQ consumer: " + e.getMessage(), e);
            }
        }
    }

    /**
     * The topics the name server knows about.
     *
     * @return the topic names on the broker
     */
    private Set<String> topicsOfNameServer() {
        try {
            MQClientInstance factory = consumer.getDefaultMQPushConsumerImpl().getmQClientFactory();
            if (factory == null) {
                return Set.of();
            }
            TopicList list = factory.getMQClientAPIImpl().getTopicListFromNameServer(options.namesrvTimeoutMs());
            return list == null ? Set.of() : list.getTopicList();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "failed to read the topic list from the name server: " + e.getMessage(), e);
            return Set.of();
        }
    }

    private Long queryOffset(MQClientInstance factory, MessageQueue queue) throws Exception {
        String address = factory.findBrokerAddressInPublish(queue.getBrokerName());
        if (address == null) {
            FindBrokerResult result = factory.findBrokerAddressInAdmin(queue.getBrokerName());
            address = result == null ? null : result.getBrokerAddr();
        }
        if (address == null) {
            return null;
        }
        QueryConsumerOffsetRequestHeader header = new QueryConsumerOffsetRequestHeader();
        header.setConsumerGroup(groupId);
        header.setTopic(queue.getTopic());
        header.setQueueId(queue.getQueueId());
        return factory.getMQClientAPIImpl().queryConsumerOffset(address, header, options.namesrvTimeoutMs());
    }

    /**
     * Build the message of the sink out of the message of the broker.
     *
     * @param raw the message of the broker
     * @return the message of the sink
     */
    private MqMessage convert(MessageExt raw) {
        Map<String, String> properties = raw.getProperties();
        Map<String, String> headers = new LinkedHashMap<>();
        if (properties != null) {
            for (Map.Entry<String, String> e : properties.entrySet()) {
                if (SYSTEM_PROPERTIES.contains(e.getKey())) {
                    continue;
                }
                headers.put(e.getKey(), e.getValue() == null ? "" : e.getValue());
            }
        }
        MqMessage message = new MqMessage();
        message.setTopic(logicalTopic(raw, headers));
        message.setKey(raw.getKeys());
        message.setValue(raw.getBody());
        message.setHeaders(headers);
        return message;
    }

    /**
     * Rebuild the name of the topic in the CDC topic space.
     *
     * <p>The name on the broker only carries the separator, so the exact name is rebuilt from the
     * headers of the message (the database and the table it belongs to).
     *
     * @param raw     the message of the broker
     * @param headers the headers of the message
     * @return the topic name in the CDC topic space
     */
    private String logicalTopic(MessageExt raw, Map<String, String> headers) {
        String db = headers.get(CdcHeaders.DB);
        String table = headers.get(CdcHeaders.TABLE);
        if (db != null && !db.isEmpty()) {
            if (table == null || table.isEmpty()) {
                // A database level DDL, it goes to its own topic
                return TopicNaming.ddlTopic(env, db);
            }
            return TopicNaming.topic(env, db, table);
        }
        return RocketMqTopics.logical(raw.getTopic(), separator);
    }

    /**
     * The listener of the consumer: it hands the messages over to the sink and waits until they
     * are landed.
     */
    private final class Listener implements MessageListenerConcurrently {

        @Override
        public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext ctx) {
            List<Slot> slots = new ArrayList<>(msgs.size());
            for (MessageExt raw : msgs) {
                Slot slot = new Slot(convert(raw), raw.getMsgId());
                slots.add(slot);
                if (!offer(slot)) {
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            // The offset is only advanced once the sink has landed the messages
            for (Slot slot : slots) {
                try {
                    if (!slot.await(options.ackTimeoutMs())) {
                        // The landing is slower than the timeout: the broker delivers the message
                        // again, so the slot must not be acknowledged later.
                        expire(slot);
                        LOG.warning("the sink did not land the message within " + options.ackTimeoutMs()
                                + "ms, a redelivery is asked for: topic="
                                + slot.message().getTopic()
                                + " key=" + slot.message().getKey()
                                + " msgId=" + slot.msgId());
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
                if (slot.failed()) {
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
                if (slot.expired()) {
                    // The message was delivered again in the meantime: this delivery is over
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        }

        /**
         * Hand a message over to the sink, waiting for a free slot in the inbox.
         *
         * @param slot the message
         * @return {@code false} when the consumer is shutting down
         */
        private boolean offer(Slot slot) {
            while (!closed) {
                try {
                    if (inbox.offer(slot, 100L, TimeUnit.MILLISECONDS)) {
                        return true;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return false;
        }
    }

    /**
     * Reads the offset of a queue from the broker.
     */
    interface OffsetQuery {

        /**
         * @param queue the queue
         * @return the offset the broker committed, {@code null} when it does not know one
         * @throws Exception when the broker cannot be asked
         */
        Long offsetOf(MessageQueue queue) throws Exception;
    }

    /**
     * A message that waits for the sink to land it.
     */
    static final class Slot {

        private final MqMessage message;

        /**
         * The id of the message on the broker.
         *
         * <p>It is the same for every delivery of the message, so it tells the deliveries of one
         * message apart from the messages themselves.
         */
        private final String msgId;

        /**
         * The number of the delivery, it tells the newest delivery of a message from the older
         * ones.
         */
        private final long sequence = DELIVERIES.incrementAndGet();

        private final CountDownLatch ack = new CountDownLatch(1);

        private volatile boolean failed;

        private volatile boolean expired;

        Slot(MqMessage message, String msgId) {
            this.message = message;
            this.msgId = msgId == null ? "" : msgId;
        }

        MqMessage message() {
            return message;
        }

        String msgId() {
            return msgId;
        }

        long sequence() {
            return sequence;
        }

        /**
         * The message has been landed.
         */
        void ack() {
            ack.countDown();
        }

        /**
         * The message has not been landed, it has to be delivered again.
         */
        void fail() {
            failed = true;
            ack.countDown();
        }

        /**
         * The delivery is over: the message was delivered again (or the broker gave up on it).
         *
         * <p>The slot must not wait for a landing any more, and the sink must not acknowledge it
         * later: the broker is going to deliver the message again.
         */
        void expire() {
            expired = true;
            ack.countDown();
        }

        boolean failed() {
            return failed;
        }

        boolean expired() {
            return expired;
        }

        boolean await(long millis) throws InterruptedException {
            return ack.await(millis, TimeUnit.MILLISECONDS);
        }
    }
}
