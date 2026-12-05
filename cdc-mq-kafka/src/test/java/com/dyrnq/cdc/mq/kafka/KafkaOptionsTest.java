package com.dyrnq.cdc.mq.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of the options of the Kafka implementation, in particular of the passthrough of the
 * options that the implementation does not know: that is how the security of the connection is
 * configured.
 */
class KafkaOptionsTest {

    private static KafkaOptions options(Map<String, String> values) {
        return new KafkaOptions(SpiOptions.of(values));
    }

    /**
     * The options of a deployment that secures the connection to the broker.
     *
     * @return the options
     */
    private static KafkaOptions secured() {
        return options(Map.of(
                "bootstrap-servers", "10.0.0.9:9092",
                "security.protocol", "SSL",
                "ssl.truststore.location", "/etc/cdc/truststore.jks",
                "ssl.truststore.password", "changeit",
                "sasl.mechanism", "PLAIN",
                "sasl.jaas.config",
                        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"cdc\""));
    }

    @Test
    @DisplayName("the options that the implementation does not know are handed over as they are")
    void theUnknownOptionsAreHandedOver() {
        Properties props = secured().clientProperties();
        assertEquals("SSL", props.get("security.protocol"));
        assertEquals("/etc/cdc/truststore.jks", props.get("ssl.truststore.location"));
        assertEquals("changeit", props.get("ssl.truststore.password"));
        assertEquals("PLAIN", props.get("sasl.mechanism"));
        assertTrue(String.valueOf(props.get("sasl.jaas.config")).contains("username=\"cdc\""));
    }

    @Test
    @DisplayName("the options of the implementation are not handed over")
    void theOwnOptionsAreNotHandedOver() {
        Properties props = options(Map.of(
                        "bootstrap-servers", "10.0.0.9:9092",
                        "acks", "all",
                        "linger-ms", "50"))
                .clientProperties();
        assertTrue(props.isEmpty(), "the options of the implementation were handed over: " + props);
    }

    @Test
    @DisplayName("the producer gets the security options")
    void theProducerGetsTheSecurityOptions() {
        Properties props = KafkaMqProducer.buildProps(secured());
        assertEquals("SSL", props.get("security.protocol"));
        assertEquals("/etc/cdc/truststore.jks", props.get("ssl.truststore.location"));
    }

    @Test
    @DisplayName("the consumer gets the security options")
    void theConsumerGetsTheSecurityOptions() {
        Properties props = KafkaMqConsumer.buildProps(secured(), "cdc-sink");
        assertEquals("SSL", props.get("security.protocol"));
        assertEquals("PLAIN", props.get("sasl.mechanism"));
    }

    @Test
    @DisplayName("the consumer gets the client id of the implementation")
    void theConsumerGetsTheClientId() {
        // Without a client id, the client of Kafka builds one out of the group id
        // ("consumer-<group>-<n>"), and the option of the implementation would do nothing
        Properties props = KafkaMqConsumer.buildProps(options(Map.of()), "cdc-sink");
        assertEquals("cdc-sink", props.get(ConsumerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    @DisplayName("the client id of the consumer is the one of the configuration")
    void theClientIdOfTheConsumerIsTheOneOfTheConfiguration() {
        Properties props = KafkaMqConsumer.buildProps(options(Map.of("client-id", "my-sink")), "cdc-sink");
        assertEquals("my-sink", props.get(ConsumerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    @DisplayName("the options of the implementation win over the passthrough")
    void theOwnOptionsWinOverThePassthrough() {
        // The passthrough is applied before the options of the implementation, so that a
        // deployment cannot break the producer by naming one of its properties
        Properties props = KafkaMqProducer.buildProps(options(Map.of("client.id", "from-the-passthrough")));
        assertEquals("cdc-capture", props.get(ProducerConfig.CLIENT_ID_CONFIG));
    }

    @Test
    @DisplayName("the brokers of the implementation win over the passthrough")
    void theBrokersOfTheImplementationWinOverThePassthrough() {
        // The brokers are an option of the implementation ("bootstrap-servers"), so the
        // passthrough of the property of the client ("bootstrap.servers") does not replace them
        Properties props = KafkaMqProducer.buildProps(options(Map.of("bootstrap.servers", "10.0.0.9:9092")));
        assertEquals(KafkaOptions.DEFAULT_BOOTSTRAP_SERVERS, props.get(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    @Test
    @DisplayName("an option spelled in camel case is the option")
    void theCamelCaseSpellingIsTheOption() {
        KafkaOptions options = options(Map.ofEntries(
                Map.entry("bootstrapServers", "10.0.0.9:9092"),
                Map.entry("clientId", "cdc-1"),
                Map.entry("acks", "all"),
                Map.entry("idempotence", "false"),
                Map.entry("maxInFlight", "3"),
                Map.entry("lingerMs", "50"),
                Map.entry("batchSize", "32768"),
                Map.entry("maxRequestSize", "1048576"),
                Map.entry("bufferMemory", "2097152"),
                Map.entry("compressionType", "lz4"),
                Map.entry("topicPartitions", "8"),
                Map.entry("replicationFactor", "3"),
                Map.entry("maxPollRecords", "100"),
                Map.entry("autoOffsetReset", "latest"),
                Map.entry("maxPollIntervalMs", "300000"),
                Map.entry("ensureTopicRetryMs", "15000")));

        assertEquals("10.0.0.9:9092", options.bootstrapServers());
        assertEquals("cdc-1", options.clientId("cdc-capture"));
        assertEquals("all", options.acks());
        assertFalse(options.idempotence());
        assertEquals(3, options.maxInFlight());
        assertEquals(50, options.lingerMs());
        assertEquals(32768, options.batchSize());
        assertEquals(1048576L, options.maxRequestSize());
        assertEquals(2097152L, options.bufferMemory());
        assertEquals("lz4", options.compressionType());
        assertEquals(8, options.topicPartitions());
        assertEquals((short) 3, options.replicationFactor());
        assertEquals(100, options.maxPollRecords());
        assertEquals("latest", options.autoOffsetReset());
        assertEquals(300000, options.maxPollIntervalMs());
        assertEquals(15000L, options.ensureTopicRetryMs());
    }

    @Test
    @DisplayName("the name with the dashes wins when both are set")
    void theNameWithTheDashesWins() {
        KafkaOptions options = options(Map.of(
                "max-in-flight", "3",
                "maxInFlight", "9",
                "linger-ms", "50",
                "lingerMs", "900"));
        assertEquals(3, options.maxInFlight());
        assertEquals(50, options.lingerMs());
    }

    @Test
    @DisplayName("the options of this implementation do not reach the client of Kafka")
    void theOwnOptionsDoNotReachTheClient() {
        Properties props = options(Map.ofEntries(
                        Map.entry("maxInFlight", "3"),
                        Map.entry("lingerMs", "50"),
                        Map.entry("batchSize", "32768"),
                        Map.entry("maxRequestSize", "1048576"),
                        Map.entry("bufferMemory", "2097152"),
                        Map.entry("topicPartitions", "8"),
                        Map.entry("replicationFactor", "3"),
                        Map.entry("maxPollRecords", "100"),
                        Map.entry("maxPollIntervalMs", "300000"),
                        Map.entry("ensureTopicRetryMs", "15000"),
                        Map.entry("security.protocol", "PLAINTEXT")))
                .clientProperties();
        assertFalse(
                props.containsKey("maxInFlight"),
                "the options of this implementation are not the properties of the client");
        assertFalse(props.containsKey("lingerMs"));
        assertFalse(props.containsKey("batchSize"));
        assertFalse(props.containsKey("maxRequestSize"));
        assertFalse(props.containsKey("bufferMemory"));
        assertFalse(props.containsKey("topicPartitions"));
        assertFalse(props.containsKey("replicationFactor"));
        assertFalse(props.containsKey("maxPollRecords"));
        assertFalse(props.containsKey("maxPollIntervalMs"));
        assertFalse(props.containsKey("ensureTopicRetryMs"));
        // the properties of the client are handed over as they are
        assertEquals("PLAINTEXT", props.get("security.protocol"));
    }
}
