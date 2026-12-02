package com.dyrnq.cdc.mq.kafka;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;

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
 */
public class KafkaMqProducer implements MqProducer {

    private static final Logger LOG = Logger.getLogger(KafkaMqProducer.class.getName());

    /**
     * Timeout (seconds) for creating a topic before the first delivery to it.
     */
    private static final int ENSURE_TOPIC_TIMEOUT_SEC = 30;

    private final KafkaProducer<String, byte[]> producer;

    private final KafkaOptions options;

    /**
     * The topics already known to exist, to avoid asking the broker once per message.
     */
    private final Set<String> ensuredTopics = ConcurrentHashMap.newKeySet();

    private volatile AdminClient admin;

    public KafkaMqProducer(KafkaOptions options) {
        this.options = options;
        this.producer = new KafkaProducer<>(buildProps(options));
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
        producer.send(record);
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
     */
    private void ensureTopic(String topic) {
        if (ensuredTopics.contains(topic)) {
            return;
        }
        synchronized (ensuredTopics) {
            if (ensuredTopics.contains(topic)) {
                return;
            }
            try {
                admin().createTopics(Collections.singletonList(
                                new NewTopic(topic, options.topicPartitions(), options.replicationFactor())))
                        .all()
                        .get(ENSURE_TOPIC_TIMEOUT_SEC, TimeUnit.SECONDS);
                ensuredTopics.add(topic);
                LOG.info("created topic " + topic + " (partitions=" + options.topicPartitions() + ", replicas="
                        + options.replicationFactor() + ")");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof TopicExistsException) {
                    ensuredTopics.add(topic);
                    return;
                }
                LOG.log(
                        Level.WARNING,
                        "failed to create topic (ignored if it already exists): " + topic + " - " + e.getCause(),
                        e.getCause());
            } catch (Exception e) {
                LOG.log(
                        Level.WARNING,
                        "failed to create topic (ignored if it already exists): " + topic + " - " + e.getMessage(),
                        e);
            }
        }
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
    public void flush() {
        producer.flush();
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
    public KafkaProducer<String, byte[]> rawProducer() {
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
