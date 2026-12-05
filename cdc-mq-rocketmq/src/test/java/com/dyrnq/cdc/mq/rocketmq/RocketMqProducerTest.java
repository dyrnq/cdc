package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.mq.MqMessage;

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
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("cdc.db", "demo");
        headers.put("cdc.table", "t_order");
        return new MqMessage("flink.demo.t_order", key, "{\"op\":0}".getBytes(StandardCharsets.UTF_8), headers);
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

    /**
     * A producer that answers a status instead of talking to a broker.
     */
    private static class FakeProducer extends DefaultMQProducer {

        /**
         * The status the broker answers.
         */
        private final SendStatus status;

        /**
         * The number of the sends.
         */
        private int sends;

        /**
         * The key of the last message.
         */
        private String key;

        FakeProducer(SendStatus status) {
            super("cdc-capture-test");
            this.status = status;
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

        @Override
        public SendResult send(Message msg)
                throws MQClientException, RemotingException, MQBrokerException, InterruptedException {
            sends++;
            key = msg.getKeys();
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
    }
}
