package com.dyrnq.cdc.mq.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * Kafka consumer implementation.
 *
 * <p>The auto commit is disabled, the sink explicitly calls {@link #commit()} once the
 * processing is done, which keeps the replay safe under the "at least once" semantics.
 */
public class KafkaMqConsumer implements MqConsumer {

    private static final java.util.logging.Logger LOG =
            java.util.logging.Logger.getLogger(KafkaMqConsumer.class.getName());

    /**
     * Timeout (seconds) when the committed offsets of the group are read.
     */
    private static final int OFFSET_TIMEOUT_SEC = 10;

    private final KafkaConsumer<String, byte[]> consumer;

    private final KafkaOptions options;

    private final String groupId;

    /**
     * The subscription of the consumer.
     *
     * <p>It is kept here instead of being read from the client on demand: the client holds its
     * lock for the whole poll, and the poll waits for the broker when the broker is unreachable.
     * Asking the client for the subscription would hang the status endpoint of the sink for as
     * long as that lasts.
     */
    private volatile Collection<String> subscribed = List.of();

    public KafkaMqConsumer(KafkaOptions options, String groupId) {
        this.options = options;
        this.groupId = groupId;
        this.consumer = new KafkaConsumer<>(buildProps(options, groupId));
        LOG.info("the Kafka consumer is created: brokers=" + options.bootstrapServers()
                + " group=" + groupId
                + " clientId=" + options.clientId("cdc-sink")
                + " autoOffsetReset=" + options.autoOffsetReset()
                + " maxPollRecords=" + options.maxPollRecords());
    }

    /**
     * Assemble the consumer properties from the configuration.
     *
     * @param options the configuration
     * @param groupId the consumer group
     * @return the Kafka properties
     */
    public static Properties buildProps(KafkaOptions options, String groupId) {
        Properties p = new Properties();
        // The options that this implementation does not know are handed over to the client first:
        // the options below are the ones of the implementation, they win over the passthrough
        p.putAll(options.clientProperties());
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        p.put(ConsumerConfig.CLIENT_ID_CONFIG, options.clientId("cdc-sink"));
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, options.autoOffsetReset());
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, options.maxPollRecords());
        p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, options.maxPollIntervalMs());
        return p;
    }

    @Override
    public void subscribe(Collection<String> topics) {
        consumer.subscribe(topics);
        this.subscribed = List.copyOf(topics);
    }

    @Override
    public void subscribeByPattern(String pattern) {
        consumer.subscribe(Pattern.compile(pattern));
        this.subscribed = List.of(pattern);
    }

    @Override
    public List<MqMessage> poll(Duration timeout) {
        ConsumerRecords<String, byte[]> records = consumer.poll(timeout);
        List<MqMessage> out = new ArrayList<>(records.count());
        for (ConsumerRecord<String, byte[]> r : records) {
            MqMessage m = new MqMessage();
            m.setTopic(r.topic());
            m.setKey(r.key());
            m.setValue(r.value());
            Map<String, String> headers = new LinkedHashMap<>();
            for (Header h : r.headers()) {
                headers.put(h.key(), h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8));
            }
            m.setHeaders(headers);
            out.add(m);
        }
        return out;
    }

    @Override
    public void commit() {
        consumer.commitSync();
    }

    @Override
    public Map<String, Map<String, Long>> committedOffsets() {
        Map<String, Map<String, Long>> committed = new LinkedHashMap<>();
        Properties props = new Properties();
        // The admin client talks to the same brokers as the consumer, so it needs the same
        // security properties
        props.putAll(options.clientProperties());
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, options.bootstrapServers());
        // The offsets are read for the status endpoint: it must not wait for a broker that does not
        // answer, so the admin client gets a timeout of its own instead of the default one (60s).
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) TimeUnit.SECONDS.toMillis(OFFSET_TIMEOUT_SEC));
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) TimeUnit.SECONDS.toMillis(OFFSET_TIMEOUT_SEC));
        AdminClient admin = AdminClient.create(props);
        try {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(OFFSET_TIMEOUT_SEC, TimeUnit.SECONDS);
            for (Map.Entry<TopicPartition, OffsetAndMetadata> e : offsets.entrySet()) {
                TopicPartition tp = e.getKey();
                Map<String, Long> partitions =
                        committed.computeIfAbsent(tp.topic(), k -> new LinkedHashMap<String, Long>());
                partitions.put(String.valueOf(tp.partition()), e.getValue().offset());
            }
        } catch (Exception e) {
            LOG.log(java.util.logging.Level.WARNING, "failed to read the committed offsets: " + e.getMessage(), e);
        } finally {
            // The close of the admin client waits for the requests that are still running: it gets a
            // timeout of its own as well, otherwise it would block the status endpoint for a minute
            admin.close(Duration.ofSeconds(OFFSET_TIMEOUT_SEC));
        }
        return committed;
    }

    /**
     * The positions the consumer group committed.
     *
     * <p>The format is the one of Kafka: {@code partition:offset}. A topic with several
     * partitions has one position per partition, they are separated by a comma.
     *
     * @return topic -&gt; position
     */
    @Override
    public Map<String, String> committedPositions() {
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Long>> e : committedOffsets().entrySet()) {
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, Long> partition : e.getValue().entrySet()) {
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(partition.getKey()).append(':').append(partition.getValue());
            }
            out.put(e.getKey(), sb.toString());
        }
        return out;
    }

    @Override
    public Collection<String> subscribedTopics() {
        return subscribed;
    }

    @Override
    public void close() {
        consumer.close();
    }

    /**
     * @return the underlying consumer, for tests
     */
    public KafkaConsumer<String, byte[]> rawConsumer() {
        return consumer;
    }
}
