package com.dyrnq.cdc.mq.kafka;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;

/**
 * The deliveries of the Kafka producer.
 *
 * <p>The client of Kafka does not report the failure of a record: {@code send()} hands out a
 * future, and the failure of the delivery shows up in that future (the broker is unreachable,
 * the authorization fails, the delivery times out). The flush of the client waits for the
 * records but does not look at their futures, so it returns normally when a record has failed.
 *
 * <p>The offset of the capture is saved after the flush of the producer, so a batch that holds
 * a record that was not delivered has to fail: otherwise the offset moves past a message that
 * was never delivered, and it is never read again.
 */
class KafkaMqProducerTest {

    @Test
    @DisplayName("a record that failed after the send is not delivered")
    void aRecordThatFailedAfterTheSendIsNotDelivered() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        // the send returned, the record fails afterwards: the broker does not answer any more
        assertTrue(
                client.errorNext(new TimeoutException("the broker does not answer")),
                "the record was not pending: the failure cannot be simulated");
        Exception e = assertThrows(Exception.class, producer::flush);
        assertTrue(e.getMessage().contains("was not delivered"), e.getMessage());
    }

    @Test
    @DisplayName("a record that failed in the middle of a batch fails the whole batch")
    void aRecordThatFailedInTheMiddleOfABatchFailsTheWholeBatch() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        producer.send(message("2"));
        producer.send(message("3"));
        // the second record of the batch fails, the first one and the third one are delivered
        client.errorNext(new TimeoutException("the broker does not answer"));
        client.errorNext(new TimeoutException("the broker does not answer"));

        Exception e = assertThrows(Exception.class, producer::flush);
        assertTrue(e.getMessage().contains("was not delivered"), e.getMessage());
        assertTrue(e.getMessage().contains("of 3"), e.getMessage());
    }

    @Test
    @DisplayName("a batch that was delivered is flushed without a failure")
    void aBatchThatWasDeliveredIsFlushedWithoutAFailure() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        producer.send(message("2"));

        assertDoesNotThrow(producer::flush);
    }

    /**
     * A record that the broker refuses for good must be told apart from a record whose delivery
     * failed for a moment: the first one is never delivered, the second one comes back.
     */
    @Test
    @DisplayName("a record that the broker refuses for good is named")
    void aRecordThatTheBrokerRefusesForGoodIsNamed() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        assertTrue(
                client.errorNext(new RecordTooLargeException("the record is too big for the broker")),
                "the record was not pending: the failure cannot be simulated");

        UndeliverableMessageException e = assertThrows(UndeliverableMessageException.class, producer::flush);
        assertEquals("flink.demo.t_order", e.topic(), "the topic of the record is not named");
        assertEquals("1", e.key(), "the key of the record is not named");
        assertTrue(e.getMessage().contains("too big"), e.getMessage());
    }

    @Test
    @DisplayName("a delivery that times out is a failure that a retry can fix")
    void aDeliveryThatTimesOutIsAFailureThatARetryCanFix() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        assertTrue(
                client.errorNext(new TimeoutException("the broker does not answer")),
                "the record was not pending: the failure cannot be simulated");

        Exception e = assertThrows(Exception.class, producer::flush);
        assertFalse(
                e instanceof UndeliverableMessageException,
                "a timeout is a failure that a retry can fix, it must not stop the capture: " + e.getMessage());
        assertTrue(e.getMessage().contains("was not delivered"), e.getMessage());
    }

    @Test
    @DisplayName("a batch that is sent again after a failure is checked on its own")
    void aBatchThatIsSentAgainAfterAFailureIsCheckedOnItsOwn() {
        MockProducer<String, byte[]> client = client();
        KafkaMqProducer producer = producer(client);

        producer.send(message("1"));
        client.errorNext(new TimeoutException("the broker does not answer"));
        assertThrows(Exception.class, producer::flush);

        // the batch is sent again (the publisher retries it): the delivery of the first
        // attempt must not fail the second one
        producer.send(message("1"));
        assertDoesNotThrow(producer::flush);
    }

    /**
     * A topic that could not be created is not created again for every record of the batch.
     *
     * <p>Creating a topic waits for the broker (30 seconds). When the broker is unreachable,
     * every record of a batch would pay that wait before it fails: a batch of a hundred
     * records would wait fifty minutes. The failure is remembered, so the wait is paid once
     * and the records in between go straight to the send, which fails right away.
     */
    @Test
    @DisplayName("a topic that could not be created is not created again for every record of the batch")
    void aTopicThatCouldNotBeCreatedIsNotCreatedAgainForEveryRecordOfTheBatch() {
        MockProducer<String, byte[]> client = client();
        CountingTopicProducer producer = new CountingTopicProducer(client, options(Map.of()), true);

        producer.send(message("1"));
        producer.send(message("2"));
        producer.send(message("3"));

        assertEquals(1, producer.attempts(), "the topic was created once, not once per record");
    }

    /**
     * The topic is created again once the wait time has passed.
     */
    @Test
    @DisplayName("a topic is created again after the wait time")
    void aTopicIsCreatedAgainAfterTheWaitTime() throws Exception {
        MockProducer<String, byte[]> client = client();
        CountingTopicProducer producer =
                new CountingTopicProducer(client, options(Map.of("ensure-topic-retry-ms", "50")), true);

        producer.send(message("1"));
        producer.send(message("2"));
        assertEquals(1, producer.attempts(), "the topic was not created again during the wait time");

        Thread.sleep(200);
        producer.send(message("3"));
        assertEquals(2, producer.attempts(), "the topic was created again after the wait time");
    }

    /**
     * A topic that exists is not created again.
     */
    @Test
    @DisplayName("a topic that was created is not created again")
    void aTopicThatWasCreatedIsNotCreatedAgain() {
        MockProducer<String, byte[]> client = client();
        CountingTopicProducer producer = new CountingTopicProducer(client, options(Map.of()), false);

        producer.send(message("1"));
        producer.send(message("2"));
        producer.send(message("3"));

        assertEquals(1, producer.attempts(), "the topic was created once");
    }

    /**
     * A client that does not complete the records on its own, so that a failure can be
     * injected into a delivery that has already returned.
     *
     * @return the client
     */
    private static MockProducer<String, byte[]> client() {
        return new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
    }

    /**
     * The options of the producer.
     *
     * @param extra the options that are added to the defaults
     * @return the options
     */
    private static KafkaOptions options(Map<String, String> extra) {
        Map<String, String> values = new HashMap<>();
        values.put("bootstrap-servers", "127.0.0.1:9092");
        values.putAll(extra);
        return new KafkaOptions(SpiOptions.of(values));
    }

    /**
     * A producer that does not talk to a broker (the topic is not created).
     *
     * @param client the client of Kafka
     * @return the producer
     */
    private static KafkaMqProducer producer(MockProducer<String, byte[]> client) {
        return new KafkaMqProducer(
                client, new KafkaOptions(SpiOptions.of(Map.of("bootstrap-servers", "127.0.0.1:9092")))) {
            @Override
            void ensureTopic(String topic) {
                // the test does not talk to a broker
            }
        };
    }

    private static MqMessage message(String key) {
        MqMessage message = new MqMessage();
        message.setTopic("flink.demo.t_order");
        message.setKey(key);
        message.setValue("{\"op\":0}".getBytes(StandardCharsets.UTF_8));
        return message;
    }

    /**
     * A producer that does not talk to a broker, but counts the attempts to create the topic.
     */
    private static class CountingTopicProducer extends KafkaMqProducer {

        private final boolean fail;

        private int attempts;

        CountingTopicProducer(Producer<String, byte[]> client, KafkaOptions options, boolean fail) {
            super(client, options);
            this.fail = fail;
        }

        @Override
        void createTopic(String topic) {
            attempts++;
            if (fail) {
                throw new IllegalStateException("the broker does not answer");
            }
        }

        int attempts() {
            return attempts;
        }
    }
}
