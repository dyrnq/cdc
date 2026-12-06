package com.dyrnq.cdc.mq.kafka;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;

/**
 * Kafka producer implementation.
 *
 * <p>Key configuration:
 * <ul>
 *     <li>{@code acks=all} + {@code enable.idempotence=true} + {@code retries=MAX_VALUE}
 *         - an idempotent producer, a retry never produces a duplicate;</li>
 *     <li>{@code max.in.flight.requests.per.connection=5}
 *         - the order inside a partition is still preserved in idempotent mode;</li>
 *     <li>the record key is the primary key - rows with the same primary key land in the
 *         same partition, which guarantees the order of the changes of a single row.</li>
 * </ul>
 *
 * <p>Kafka transactions are not used: this implementation has no checkpoint semantics, it
 * relies on "an idempotent producer + commit the offset once the sink has processed the
 * message" instead.
 *
 * <p><b>The delivery of every record is checked</b>: the client of Kafka does not report the
 * failure of a record, it hands out a future, and the future is the only place where the
 * failure shows up (the broker is unreachable, the authorization fails, the delivery times
 * out). The flush of the client waits for the records but does not look at their futures, so
 * the flush of this implementation checks them: a batch that holds a record that was not
 * delivered fails as a whole, and the offset of the capture does not move past it.
 *
 * <p><b>A record that the broker refuses for good is told apart</b>: a record that is bigger
 * than the broker accepts, a topic the client is not allowed to write to. A retry cannot fix
 * them, so they are reported as {@link UndeliverableMessageException} (with the message, so
 * that the operator knows which record it is about) and the capture stops the delivery
 * instead of retrying the batch for ever.
 */
public class KafkaMqProducer implements MqProducer {

    private static final Logger LOG = Logger.getLogger(KafkaMqProducer.class.getName());

    /**
     * Timeout (seconds) for creating a topic before the first delivery to it.
     */
    private static final int ENSURE_TOPIC_TIMEOUT_SEC = 30;

    /**
     * How long the check of a delivery waits (seconds).
     *
     * <p>The flush of the client has already waited for the records, so the check returns at
     * once; the timeout is the belt and the braces against a client that does not do what it
     * says.
     */
    private static final int DELIVERY_CHECK_TIMEOUT_SEC = 60;

    private final Producer<String, byte[]> producer;

    private final KafkaOptions options;

    /**
     * The deliveries of the records that were sent but not checked yet.
     *
     * <p>They are the futures of {@code send()}: the only place where the failure of a
     * delivery shows up. The message is kept next to the future: a record that the broker
     * refuses for good has to be named (the topic, the key), so that the operator knows what
     * has to be repaired.
     */
    private final List<Pending> deliveries = new ArrayList<>();

    /**
     * The topics already known to exist, to avoid asking the broker once per message.
     */
    private final Set<String> ensuredTopics = ConcurrentHashMap.newKeySet();

    /**
     * The moment when the creation of a topic failed for the last time.
     *
     * <p>Creating a topic waits for the broker, and the wait is long (30 seconds). When the
     * broker is unreachable, every record of a batch would pay that wait before it fails, so
     * the failure is remembered: the topic is not created again until the wait time has
     * passed.
     */
    private final Map<String, Long> topicFailures = new ConcurrentHashMap<>();

    private volatile AdminClient admin;

    public KafkaMqProducer(KafkaOptions options) {
        this(new KafkaProducer<>(buildProps(options)), options);
    }

    /**
     * Creates a producer on top of an existing client.
     *
     * @param producer the client of Kafka
     * @param options  the configuration
     */
    KafkaMqProducer(Producer<String, byte[]> producer, KafkaOptions options) {
        this.producer = producer;
        this.options = options;
        LOG.info("the Kafka producer is created: brokers=" + options.bootstrapServers()
                + " clientId=" + options.clientId("cdc-capture")
                + " acks=" + options.acks()
                + " idempotence=" + options.idempotence()
                + " compression=" + options.compressionType());
    }

    /**
     * Assemble the producer properties from the configuration.
     *
     * @param options the configuration
     * @return the Kafka properties
     */
    public static Properties buildProps(KafkaOptions options) {
        Properties p = new Properties();
        // The options that this implementation does not know are handed over to the client first:
        // the options below are the ones of the implementation, they win over the passthrough
        p.putAll(options.clientProperties());
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, options.clientId("cdc-capture"));
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, options.acks());
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, options.idempotence());
        p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, options.maxInFlight());
        p.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        p.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, (int) options.maxRequestSize());
        p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, options.bufferMemory());
        p.put(ProducerConfig.LINGER_MS_CONFIG, options.lingerMs());
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, options.batchSize());
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, options.compressionType());
        return p;
    }

    @Override
    public void send(MqMessage message) {
        if (message == null || message.getTopic() == null) {
            throw new IllegalArgumentException("message/topic must not be null");
        }
        ensureTopic(message.getTopic());
        ProducerRecord<String, byte[]> record =
                new ProducerRecord<>(message.getTopic(), message.getKey(), message.getValue());
        if (message.getHeaders() != null) {
            Headers headers = record.headers();
            for (java.util.Map.Entry<String, String> e : message.getHeaders().entrySet()) {
                String v = e.getValue() == null ? "" : e.getValue();
                headers.add(e.getKey(), v.getBytes(StandardCharsets.UTF_8));
            }
        }
        try {
            // The future of the delivery is kept: it is the only place where the failure of
            // the record shows up (the client does not report it anywhere else)
            Future<RecordMetadata> delivery = producer.send(record);
            synchronized (deliveries) {
                deliveries.add(new Pending(message, delivery));
            }
        } catch (RuntimeException e) {
            // The batch is abandoned (the caller sends it again): the deliveries of its
            // records are not checked any more, they would fail for a reason that has nothing
            // to do with the records of the next attempt
            synchronized (deliveries) {
                deliveries.clear();
            }
            if (KafkaErrors.isPermanent(e)) {
                // The client refused the record itself (it is bigger than the broker would
                // ever accept): a retry cannot succeed.
                throw new UndeliverableMessageException(message, KafkaErrors.reasonOf(e), e);
            }
            throw e;
        }
    }

    /**
     * Create the topic before the first delivery to it.
     *
     * <p>The number of partitions directly determines how far the sink can scale out (inside
     * one consumer group a partition can only have one consumer at a time), so the partition
     * count follows the {@code topic-partitions} option and the replication factor follows
     * {@code replication-factor}.
     *
     * <p>When the broker is unreachable only a warning is logged and no error is thrown - the
     * real failure surfaces on {@code send()} and is retried by the publishing thread, so that
     * "failing to create a topic" never means "losing data".
     *
     * <p>The wait for the broker is long (30 seconds), so it is not paid by every record of a
     * batch: a topic whose creation failed is not created again until the
     * {@code ensure-topic-retry-ms} wait time has passed. The records in between go straight
     * to the send, which fails right away when the broker is down - the publishing thread
     * retries the batch, and the topic is created again on the next attempt.
     */
    void ensureTopic(String topic) {
        if (ensuredTopics.contains(topic)) {
            return;
        }
        if (failedRecently(topic)) {
            return;
        }
        synchronized (ensuredTopics) {
            if (ensuredTopics.contains(topic)) {
                return;
            }
            try {
                createTopic(topic);
                ensuredTopics.add(topic);
                topicFailures.remove(topic);
                LOG.info("created topic " + topic + " (partitions=" + options.topicPartitions() + ", replicas="
                        + options.replicationFactor() + ")");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    ensuredTopics.add(topic);
                    topicFailures.remove(topic);
                    return;
                }
                topicFailures.put(topic, System.currentTimeMillis());
                LOG.log(
                        Level.WARNING,
                        "failed to create topic (ignored if it already exists): " + topic + " - " + e.getCause(),
                        e.getCause());
            } catch (Exception e) {
                topicFailures.put(topic, System.currentTimeMillis());
                LOG.log(
                        Level.WARNING,
                        "failed to create topic (ignored if it already exists): " + topic + " - " + e.getMessage(),
                        e);
            }
        }
    }

    /**
     * @param topic the topic
     * @return whether the creation of the topic failed a moment ago
     */
    private boolean failedRecently(String topic) {
        Long failedAt = topicFailures.get(topic);
        if (failedAt == null) {
            return false;
        }
        if (System.currentTimeMillis() - failedAt < options.ensureTopicRetryMs()) {
            return true;
        }
        // the wait time is over: the topic is created again
        topicFailures.remove(topic);
        return false;
    }

    /**
     * Creates the topic on the broker.
     *
     * @param topic the topic
     * @throws Exception when the broker did not create the topic
     */
    void createTopic(String topic) throws Exception {
        admin().createTopics(Collections.singletonList(
                        new NewTopic(topic, options.topicPartitions(), options.replicationFactor())))
                .all()
                .get(ENSURE_TOPIC_TIMEOUT_SEC, TimeUnit.SECONDS);
    }

    private AdminClient admin() {
        AdminClient a = this.admin;
        if (a == null) {
            synchronized (this) {
                a = this.admin;
                if (a == null) {
                    Properties props = new Properties();
                    // The admin client talks to the same brokers as the producer, so it needs
                    // the same security properties
                    props.putAll(options.clientProperties());
                    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
                    props.put(AdminClientConfig.CLIENT_ID_CONFIG, options.clientId("cdc-capture") + "-admin");
                    a = AdminClient.create(props);
                    this.admin = a;
                }
            }
        }
        return a;
    }

    @Override
    public void flush() throws Exception {
        // The flush of the client waits for the records, but it does not look at their
        // futures: it returns normally when a record has failed (the broker is unreachable,
        // the authorization fails, the delivery times out). The offset of the capture is saved
        // after this method returns, so a batch that holds a record that was not delivered has
        // to fail here - otherwise the offset moves past a message that was never delivered.
        producer.flush();
        List<Pending> batch;
        synchronized (deliveries) {
            batch = new ArrayList<>(deliveries);
            deliveries.clear();
        }
        checkDeliveries(batch);
    }

    /**
     * Checks that every record of the batch has been delivered.
     *
     * @param batch the deliveries of the records of the batch
     * @throws Exception when a record of the batch was not delivered
     */
    private void checkDeliveries(List<Pending> batch) throws Exception {
        for (int i = 0; i < batch.size(); i++) {
            Pending pending = batch.get(i);
            try {
                pending.delivery.get(DELIVERY_CHECK_TIMEOUT_SEC, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (KafkaErrors.isPermanent(cause)) {
                    // The broker refused this record for good (it is too big, the client is
                    // not allowed to write to the topic): a retry cannot succeed, so the
                    // record is named and the capture is told that it has to stop.
                    throw new UndeliverableMessageException(pending.message, KafkaErrors.reasonOf(cause), cause);
                }
                throw new IllegalStateException(
                        "the record " + (i + 1) + " of " + batch.size() + " was not delivered: " + cause.getMessage()
                                + " (topic " + pending.message.getTopic() + ", key " + pending.message.getKey() + ")",
                        cause);
            } catch (TimeoutException e) {
                throw new IllegalStateException(
                        "the record " + (i + 1) + " of " + batch.size() + " was not delivered in "
                                + DELIVERY_CHECK_TIMEOUT_SEC + "s",
                        e);
            }
        }
    }

    /**
     * A record that was sent and whose delivery is not checked yet.
     */
    private static class Pending {

        /**
         * The message that was sent.
         */
        private final MqMessage message;

        /**
         * The future of the delivery: the only place where the failure of the record shows up.
         */
        private final Future<RecordMetadata> delivery;

        Pending(MqMessage message, Future<RecordMetadata> delivery) {
            this.message = message;
            this.delivery = delivery;
        }
    }

    @Override
    public void close() {
        producer.close();
        AdminClient a = this.admin;
        if (a != null) {
            try {
                a.close();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "failed to close the AdminClient", e);
            }
        }
    }

    /**
     * @return the underlying producer, for tests
     */
    public Producer<String, byte[]> rawProducer() {
        return producer;
    }

    /**
     * Read the last value of a header.
     *
     * @param headers the headers
     * @param name    the header name
     * @return the value, or {@code null} when absent
     */
    public static String lastHeader(Headers headers, String name) {
        Header h = headers.lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
