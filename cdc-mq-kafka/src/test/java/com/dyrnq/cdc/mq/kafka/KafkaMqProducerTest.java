package com.dyrnq.cdc.mq.kafka;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.mq.MqMessage;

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
     * A client that does not complete the records on its own, so that a failure can be
     * injected into a delivery that has already returned.
     *
     * @return the client
     */
    private static MockProducer<String, byte[]> client() {
        return new MockProducer<>(false, null, new StringSerializer(), new ByteArraySerializer());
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
}
