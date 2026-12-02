package com.dyrnq.cdc.mq.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of the configuration of the Kafka implementation.
 *
 * <p>The properties are validated against the schema of the Kafka client itself
 * ({@code ConsumerConfig.configDef()} / {@code ProducerConfig.configDef()}), so a value of the
 * wrong type — a {@code long} where the client expects a 32-bit integer, for instance — is
 * caught without a broker.
 */
class KafkaConfigTest {

    private static KafkaOptions options(Map<String, String> values) {
        return new KafkaOptions(SpiOptions.of(values));
    }

    @Test
    @DisplayName("the properties of the consumer are valid")
    void theConsumerPropertiesAreValid() {
        Properties props = KafkaMqConsumer.buildProps(options(null), "cdc-sink");
        ConsumerConfig.configDef().parse(props);
    }

    @Test
    @DisplayName("the properties of the producer are valid")
    void theProducerPropertiesAreValid() {
        Properties props = KafkaMqProducer.buildProps(options(null));
        ProducerConfig.configDef().parse(props);
    }

    @Test
    @DisplayName("the properties of the consumer are valid with the options of the configuration")
    void theConsumerPropertiesAreValidWithTheOptions() {
        Properties props = KafkaMqConsumer.buildProps(
                options(Map.of(
                        "bootstrap-servers", "10.0.0.9:9092",
                        "auto-offset-reset", "latest",
                        "max-poll-records", "100",
                        "max-poll-interval-ms", "300000")),
                "cdc-sink");
        ConsumerConfig.configDef().parse(props);
        assertEquals("10.0.0.9:9092", props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals("latest", props.get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG));
    }

    @Test
    @DisplayName("the properties of the producer are valid with the options of the configuration")
    void theProducerPropertiesAreValidWithTheOptions() {
        Properties props = KafkaMqProducer.buildProps(options(Map.of(
                "bootstrap-servers", "10.0.0.9:9092",
                "acks", "all",
                "idempotence", "true",
                "max-in-flight", "3",
                "linger-ms", "50",
                "batch-size", "32768",
                "compression-type", "lz4")));
        ProducerConfig.configDef().parse(props);
        assertEquals("all", props.get(ProducerConfig.ACKS_CONFIG));
        assertEquals("lz4", props.get(ProducerConfig.COMPRESSION_TYPE_CONFIG));
    }

    @Test
    @DisplayName("the default of the poll interval fits into the 32-bit integer of the client")
    void theDefaultPollIntervalFits() {
        // Kafka declares max.poll.interval.ms as a 32-bit integer: a long would be rejected
        // when the properties are parsed ("Expected value to be a 32-bit integer")
        assertTrue(options(null).maxPollIntervalMs() <= Integer.MAX_VALUE);
        assertEquals(600_000, options(null).maxPollIntervalMs());
    }

    @Test
    @DisplayName("an option that is not a number is rejected")
    void anOptionThatIsNotANumberIsRejected() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> options(Map.of("max-poll-interval-ms", "abc")).maxPollIntervalMs());
        assertTrue(e.getMessage().contains("max-poll-interval-ms"), e.getMessage());
    }
}
