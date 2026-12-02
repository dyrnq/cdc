package com.dyrnq.cdc.mq.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of the Kafka consumer that do not need a broker.
 */
class KafkaMqConsumerTest {

    private static KafkaMqConsumer consumer() {
        return new KafkaMqConsumer(new KafkaOptions(SpiOptions.of(Map.of())), "cdc-sink");
    }

    @Test
    @DisplayName("the pattern of the subscription is kept, so that the status endpoint does not wait for the broker")
    void thePatternOfTheSubscriptionIsKept() {
        KafkaMqConsumer consumer = consumer();
        try {
            consumer.subscribeByPattern("^flink\\..*");
            assertEquals(List.of("^flink\\..*"), consumer.subscribedTopics());
        } finally {
            consumer.close();
        }
    }

    @Test
    @DisplayName("the topics of the subscription are kept")
    void theTopicsOfTheSubscriptionAreKept() {
        KafkaMqConsumer consumer = consumer();
        try {
            consumer.subscribe(List.of("flink.demo.t_order"));
            assertEquals(List.of("flink.demo.t_order"), consumer.subscribedTopics());
        } finally {
            consumer.close();
        }
    }
}
