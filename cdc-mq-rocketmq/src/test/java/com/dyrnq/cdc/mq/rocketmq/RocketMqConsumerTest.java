package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * The messages that wait for the sink in the RocketMQ consumer.
 *
 * <p>A landing that is slower than {@code ack-timeout-ms} makes the broker deliver the message
 * again. The consumer must not pile up a slot per delivery: the list of the delivered messages
 * would grow with every redelivery, and the sink would acknowledge a message that the broker is
 * going to deliver again.
 */
class RocketMqConsumerTest {

    /**
     * @param msgId the id of the message on the broker
     * @param key   the key of the message
     * @return the slot of a delivery
     */
    private static RocketMqConsumer.Slot slot(String msgId, String key) {
        MqMessage message = new MqMessage();
        message.setTopic("flink.demo.t_order");
        message.setKey(key);
        return new RocketMqConsumer.Slot(message, msgId);
    }

    @Test
    @DisplayName("only the newest delivery of a message is kept")
    void onlyTheNewestDeliveryIsKept() {
        List<RocketMqConsumer.Slot> delivered = new ArrayList<>();
        RocketMqConsumer.Slot first = slot("msg-1", "a");
        RocketMqConsumer.Slot second = slot("msg-1", "a");

        RocketMqConsumer.rememberNewest(delivered, first);
        RocketMqConsumer.rememberNewest(delivered, second);

        assertEquals(1, delivered.size(), "the list grew with the redelivery of the message");
        assertSame(second, delivered.get(0), "the newest delivery is the one that is kept");
        assertTrue(first.expired(), "the older delivery is over");
        assertFalse(second.expired(), "the newest delivery waits for its landing");
    }

    @Test
    @DisplayName("the deliveries of two messages are kept apart")
    void theDeliveriesOfTwoMessagesAreKeptApart() {
        List<RocketMqConsumer.Slot> delivered = new ArrayList<>();

        RocketMqConsumer.rememberNewest(delivered, slot("msg-1", "a"));
        RocketMqConsumer.rememberNewest(delivered, slot("msg-2", "b"));

        assertEquals(2, delivered.size());
    }

    @Test
    @DisplayName("the newest delivery is kept when it was polled first")
    void theNewestDeliveryIsKeptWhenItWasPolledFirst() {
        List<RocketMqConsumer.Slot> delivered = new ArrayList<>();
        // the newer delivery is polled first, the older one comes out of the inbox after it
        RocketMqConsumer.Slot older = slot("msg-1", "a");
        RocketMqConsumer.Slot newer = slot("msg-1", "a");
        assertTrue(newer.sequence() > older.sequence(), "the second delivery is the newer one");

        RocketMqConsumer.rememberNewest(delivered, newer);
        RocketMqConsumer.rememberNewest(delivered, older);

        assertEquals(1, delivered.size());
        assertSame(newer, delivered.get(0), "the newest delivery is the one that is kept");
        assertTrue(older.expired(), "the older delivery is over");
    }
}
