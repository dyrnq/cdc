package com.dyrnq.cdc.mq.kafka;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the Kafka implementation.
 *
 * <p>They are read from the options namespace of the application
 * ({@code cdc.capture.mq.options.*} / {@code cdc.sink.mq.options.*}), the keys are the ones
 * below:
 * <ul>
 *     <li>{@code bootstrap-servers} — the brokers, comma separated (default {@code 127.0.0.1:9092})</li>
 *     <li>{@code client-id} — the client id of the producer (default {@code cdc-capture})</li>
 *     <li>{@code acks} — the producer {@code acks} (default {@code all})</li>
 *     <li>{@code idempotence} — the idempotent producer (default {@code true})</li>
 *     <li>{@code max-in-flight} — the in-flight requests per connection (default {@code 5})</li>
 *     <li>{@code linger-ms} — the producer linger (default {@code 20})</li>
 *     <li>{@code batch-size} — the producer batch size in bytes (default {@code 65536})</li>
 *     <li>{@code max-request-size} — the maximum size of a record (default 50 MB)</li>
 *     <li>{@code buffer-memory} — the producer buffer memory (default 50 MB)</li>
 *     <li>{@code compression-type} — the compression (default {@code none})</li>
 *     <li>{@code topic-partitions} — the partitions of a topic that is created automatically</li>
 *     <li>{@code replication-factor} — the replicas of a topic that is created automatically</li>
 *     <li>{@code max-poll-records} — the records of a single poll (default {@code 500})</li>
 *     <li>{@code auto-offset-reset} — {@code earliest} (default) or {@code latest}</li>
 *     <li>{@code max-poll-interval-ms} — the maximum interval between two polls (default 10 min)</li>
 *     <li>{@code ensure-topic-retry-ms} — how long a topic that could not be created is not
 *         created again (default {@code 30000})</li>
 * </ul>
 *
 * <p><b>The options that this implementation does not know are handed over to the client of
 * Kafka</b>, as they are. That is how the security of the connection is configured:
 * <pre>{@code
 * cdc.capture.mq.options.security.protocol: SSL
 * cdc.capture.mq.options.ssl.truststore.location: /etc/cdc/truststore.jks
 * cdc.capture.mq.options.ssl.truststore.password: changeit
 * cdc.capture.mq.options.sasl.mechanism: PLAIN
 * cdc.capture.mq.options.sasl.jaas.config: org.apache.kafka.common.security.plain.PlainLoginModule required username="cdc" password="secret";
 * }</pre>
 * The names of the properties of the client are the ones of Kafka itself (with the dots), the
 * options of this implementation are the ones above (with the dashes). The camel case spelling
 * of an option is the same option: {@code maxPollRecords} configures {@code max-poll-records},
 * and the name with the dashes wins when both are set.
 */
public class KafkaOptions {

    /**
     * The default brokers.
     */
    public static final String DEFAULT_BOOTSTRAP_SERVERS = "127.0.0.1:9092";

    /**
     * The options that this implementation reads itself; the other ones are handed over to the
     * client of Kafka.
     *
     * <p>The name of an option is written with the dashes, and the camel case spelling of it is
     * the same option (see {@link SpiOptions#camelCase(String)}).
     */
    private static final List<String> OWN_OPTIONS = List.of(
            "bootstrap-servers",
            "client-id",
            "acks",
            "idempotence",
            "max-in-flight",
            "linger-ms",
            "batch-size",
            "max-request-size",
            "buffer-memory",
            "compression-type",
            "topic-partitions",
            "replication-factor",
            "max-poll-records",
            "auto-offset-reset",
            "max-poll-interval-ms",
            "ensure-topic-retry-ms");

    /**
     * The keys of the options that this implementation reads itself: the name with the dashes and
     * the camel case spelling of it.
     *
     * <p>Both of them are kept away from the client of Kafka: the client complains about a
     * configuration it does not know, and the value of the option would be ignored anyway.
     */
    private static final Set<String> OWN_KEYS = ownKeys();

    /**
     * The keys of the options that this implementation reads itself.
     *
     * @return the keys
     */
    private static Set<String> ownKeys() {
        Set<String> keys = new HashSet<>();
        for (String name : OWN_OPTIONS) {
            keys.add(name);
            keys.add(SpiOptions.camelCase(name));
        }
        return Collections.unmodifiableSet(keys);
    }

    private final SpiOptions options;

    /**
     * @param options the raw options of the implementation
     */
    public KafkaOptions(SpiOptions options) {
        this.options = options == null ? SpiOptions.of(null) : options;
    }

    /**
     * @return the brokers, comma separated
     */
    public String bootstrapServers() {
        return options.getAny(DEFAULT_BOOTSTRAP_SERVERS, "bootstrap-servers");
    }

    /**
     * @param defaultClientId the client id to use when the option is not set
     * @return the client id
     */
    public String clientId(String defaultClientId) {
        return options.getAny(defaultClientId, "client-id");
    }

    /**
     * @return the producer acks
     */
    public String acks() {
        return options.getAny("all", "acks");
    }

    /**
     * @return whether the idempotent producer is enabled
     */
    public boolean idempotence() {
        return options.getBoolean("idempotence", true);
    }

    /**
     * @return the in-flight requests per connection
     */
    public int maxInFlight() {
        return options.getInt("max-in-flight", 5);
    }

    /**
     * @return the producer linger (ms)
     */
    public int lingerMs() {
        return options.getInt("linger-ms", 20);
    }

    /**
     * @return the producer batch size (bytes)
     */
    public int batchSize() {
        return options.getInt("batch-size", 65536);
    }

    /**
     * @return the maximum size of a record (bytes)
     */
    public long maxRequestSize() {
        return options.getLong("max-request-size", 50L * 1024 * 1024);
    }

    /**
     * @return the producer buffer memory (bytes)
     */
    public long bufferMemory() {
        return options.getLong("buffer-memory", 50L * 1024 * 1024);
    }

    /**
     * @return the compression type
     */
    public String compressionType() {
        return options.getAny("none", "compression-type");
    }

    /**
     * @return the number of partitions of a topic that is created automatically
     */
    public int topicPartitions() {
        return options.getInt("topic-partitions", 1);
    }

    /**
     * @return the replication factor of a topic that is created automatically
     */
    public short replicationFactor() {
        return (short) options.getInt("replication-factor", 1);
    }

    /**
     * @return the records of a single poll
     */
    public int maxPollRecords() {
        return options.getInt("max-poll-records", 500);
    }

    /**
     * @return the initial offset strategy ({@code earliest} or {@code latest})
     */
    public String autoOffsetReset() {
        return options.getAny("earliest", "auto-offset-reset");
    }

    /**
     * @return the maximum interval between two polls (milliseconds)
     *
     *     <p>Kafka declares it as a 32-bit integer, so it is an {@code int} here too: a
     *     {@code long} would be rejected by the client when the properties are parsed.
     */
    public int maxPollIntervalMs() {
        return options.getInt("max-poll-interval-ms", 600_000);
    }

    /**
     * @return how long a topic that could not be created is not created again (milliseconds)
     *
     *     <p>Creating a topic waits for the broker (30 seconds), and the wait happens once
     *     per record as long as the broker is unreachable. The wait is remembered for that
     *     long, so that the records of a batch do not each pay it.
     */
    public long ensureTopicRetryMs() {
        return options.getLong("ensure-topic-retry-ms", 30_000L);
    }

    /**
     * The properties that the client of Kafka gets on top of the ones of this implementation.
     *
     * <p>They are the options of the namespace that this implementation does not read itself,
     * handed over as they are: the security of the connection (the TLS of the transport and the
     * SASL of the ACL) is configured that way, and so is the tuning of the client that this
     * implementation does not expose.
     *
     * @return the properties
     */
    public Properties clientProperties() {
        Properties p = new Properties();
        for (Map.Entry<String, String> e : options.asMap().entrySet()) {
            if (!OWN_KEYS.contains(e.getKey())) {
                p.put(e.getKey(), e.getValue());
            }
        }
        return p;
    }
}
