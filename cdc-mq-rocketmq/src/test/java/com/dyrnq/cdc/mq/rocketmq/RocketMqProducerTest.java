package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;

/**
 * The deliveries of the RocketMQ producer.
 *
 * <p>The send is synchronous, but the broker can answer that it did not store the message: the
 * message is then lost when the master dies, and the client does not send it again. Such a
 * delivery must be a failure, so that the batch is sent again and the offset does not move past
 * it.
 */
class RocketMqProducerTest {

    /**
     * @param key the key of the message
     * @return a message of the topic of the test
     */
    private static MqMessage message(String key) {
        return message("flink.demo.t_order", key);
    }

    /**
     * @param topic the topic of the message
     * @param key   the key of the message
     * @return a message of the topic
     */
    private static MqMessage message(String topic, String key) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("cdc.db", "demo");
        headers.put("cdc.table", "t_order");
        return new MqMessage(topic, key, "{\"op\":0}".getBytes(StandardCharsets.UTF_8), headers);
    }

    /**
     * @param fake the producer that answers the status
     * @return a producer that uses it
     */
    private static RocketMqProducer producer(FakeProducer fake) {
        return new RocketMqProducer(new RocketMqOptions(null), fake);
    }

    @Test
    @DisplayName("a message that the broker stored is delivered")
    void aStoredMessageIsDelivered() throws Exception {
        FakeProducer fake = new FakeProducer(SendStatus.SEND_OK);
        RocketMqProducer producer = producer(fake);

        producer.send(message("42"));

        assertEquals(1, fake.sends(), "the message was not sent");
        assertEquals("42", fake.key(), "the key was not sent: " + fake.key());
    }

    @Test
    @DisplayName("a message that the broker did not store is a failure")
    void aMessageThatWasNotStoredIsAFailure() {
        FakeProducer fake = new FakeProducer(SendStatus.FLUSH_SLAVE_TIMEOUT);
        RocketMqProducer producer = producer(fake);

        RocketMqNotStoredException e =
                assertThrows(RocketMqNotStoredException.class, () -> producer.send(message("42")));

        assertTrue(e.getMessage().contains("FLUSH_SLAVE_TIMEOUT"), e.getMessage());
        assertEquals(1, fake.sends(), "the message was not sent");
    }

    @Test
    @DisplayName("a message without a key is a failure too when the broker did not store it")
    void aMessageWithoutAKeyIsAFailureToo() {
        FakeProducer fake = new FakeProducer(SendStatus.FLUSH_DISK_TIMEOUT);
        RocketMqProducer producer = producer(fake);

        MqMessage message = message(null);

        RocketMqNotStoredException e = assertThrows(RocketMqNotStoredException.class, () -> producer.send(message));

        assertTrue(e.getMessage().contains("FLUSH_DISK_TIMEOUT"), e.getMessage());
    }

    @Test
    @DisplayName("a message that is too big is a message that will never be delivered")
    void aMessageThatIsTooBigIsAMessageThatWillNeverBeDelivered() {
        // the client of RocketMQ checks the size of the message itself: it refuses the ones that
        // are bigger than its own limit (4 MB by default), and no retry will ever write them
        MQClientException failure = new MQClientException(
                ResponseCode.MESSAGE_ILLEGAL, "the message body size over max value, MAX: 4194304");
        FakeProducer fake = new FakeProducer(failure);
        RocketMqProducer producer = producer(fake);

        UndeliverableMessageException e =
                assertThrows(UndeliverableMessageException.class, () -> producer.send(message("42")));

        assertTrue(e.getMessage().contains("the message body size over max value"), e.getMessage());
        assertEquals("flink.demo.t_order", e.topic(), "the topic of the message is missing");
        assertEquals("42", e.key(), "the key of the message is missing");
    }

    @Test
    @DisplayName("a topic that the client is not allowed to write to is a message that will never be delivered")
    void aTopicThatIsNotAllowedIsAMessageThatWillNeverBeDelivered() {
        MQBrokerException failure = new MQBrokerException(
                ResponseCode.NO_PERMISSION,
                "the producer is not authorized to send message to topic[flink-demo-t_order]");
        FakeProducer fake = new FakeProducer(failure);
        RocketMqProducer producer = producer(fake);

        UndeliverableMessageException e =
                assertThrows(UndeliverableMessageException.class, () -> producer.send(message("42")));

        assertTrue(e.getMessage().contains("not authorized"), e.getMessage());
        assertEquals("flink.demo.t_order", e.topic(), "the topic of the message is missing");
        assertEquals("42", e.key(), "the key of the message is missing");
    }

    @Test
    @DisplayName("a name server that is down is an ordinary failure")
    void aNameServerThatIsDownIsAnOrdinaryFailure() {
        // the name server can be down, and the answer is the same one: the failure has to be
        // retried, not taken for a permanent one
        MQClientException failure = new MQClientException("No route info of this topic: flink-demo-t_order", null);
        FakeProducer fake = new FakeProducer(failure);
        RocketMqProducer producer = producer(fake);

        Exception e = assertThrows(Exception.class, () -> producer.send(message("42")));

        assertTrue(
                e instanceof MQClientException,
                "the failure of a name server that is down is not the one of the client: " + e);
        assertFalse(
                e instanceof UndeliverableMessageException,
                "a name server that is down was taken for a permanent failure: " + e.getMessage());
    }

    @Test
    @DisplayName("the messages of two tables whose names hold the separator do not share a topic")
    void twoTablesDoNotShareATopic() throws Exception {
        FakeProducer fake = new FakeProducer(SendStatus.SEND_OK);
        RocketMqProducer producer = producer(fake);

        producer.send(message("flink.demo.t-order", "42"));
        String first = fake.topic();
        producer.send(message("flink.demo-t.order", "42"));
        String second = fake.topic();

        assertEquals("flink-demo-t%Sorder", first, "the topic of the first table is wrong");
        assertEquals("flink-demo%St-order", second, "the topic of the second table is wrong");
        assertNotEquals(first, second, "the two tables of the source must not share a topic");
    }

    /**
     * A producer that answers a status instead of talking to a broker.
     */
    private static class FakeProducer extends DefaultMQProducer {

        /**
         * The status the broker answers.
         */
        private final SendStatus status;

        /**
         * The failure the broker answers, {@code null} when it answers a status.
         */
        private final Exception failure;

        /**
         * The number of the sends.
         */
        private int sends;

        /**
         * The key of the last message.
         */
        private String key;

        /**
         * The topic of the last message.
         */
        private String topic;

        FakeProducer(SendStatus status) {
            this(status, null);
        }

        FakeProducer(Exception failure) {
            this(null, failure);
        }

        FakeProducer(SendStatus status, Exception failure) {
            super("cdc-capture-test");
            this.status = status;
            this.failure = failure;
        }

        /**
         * @return the number of the sends
         */
        int sends() {
            return sends;
        }

        /**
         * @return the key of the last message
         */
        String key() {
            return key;
        }

        /**
         * @return the topic of the last message
         */
        String topic() {
            return topic;
        }

        @Override
        public SendResult send(Message msg)
                throws MQClientException, RemotingException, MQBrokerException, InterruptedException {
            sends++;
            key = msg.getKeys();
            topic = msg.getTopic();
            if (failure != null) {
                throwIt();
            }
            SendResult result = new SendResult();
            result.setSendStatus(status);
            result.setMsgId("msg-" + sends);
            return result;
        }

        @Override
        public SendResult send(Message msg, MessageQueueSelector selector, Object arg)
                throws MQClientException, RemotingException, MQBrokerException, InterruptedException {
            return send(msg);
        }

        /**
         * Throws the failure the broker answers.
         *
         * @throws MQClientException     when the client refuses
         * @throws RemotingException    when the broker cannot be reached
         * @throws MQBrokerException    when the broker refuses
         * @throws InterruptedException when the thread is interrupted
         */
        private void throwIt() throws MQClientException, RemotingException, MQBrokerException, InterruptedException {
            if (failure instanceof MQClientException) {
                throw (MQClientException) failure;
            }
            if (failure instanceof RemotingException) {
                throw (RemotingException) failure;
            }
            if (failure instanceof MQBrokerException) {
                throw (MQBrokerException) failure;
            }
            throw new IllegalStateException(failure);
        }
    }
}
