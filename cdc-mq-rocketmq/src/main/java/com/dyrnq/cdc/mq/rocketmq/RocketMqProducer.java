package com.dyrnq.cdc.mq.rocketmq;

import java.util.List;
import java.util.Map;
import java.util.logging.Logger;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;

/**
 * RocketMQ producer implementation.
 *
 * <p>Key configuration:
 * <ul>
 *     <li>the message key is the primary key of the row and a {@link MessageQueueSelector}
 *         puts the messages of the same key into the same queue: a queue is consumed in the
 *         order it was written, so the changes of a single row keep their order (the same
 *         guarantee the Kafka implementation gets from the partition of the record key);</li>
 *     <li>the send is synchronous, so the message is already durable on the broker when
 *         {@link #send(MqMessage)} returns - {@link #flush()} therefore has nothing left to do;</li>
 *     <li>the headers of the message become the user properties of the RocketMQ message; the
 *         ones with an empty value are left out, because the client rejects a blank property.</li>
 * </ul>
 */
public class RocketMqProducer implements MqProducer {

    private static final Logger LOG = Logger.getLogger(RocketMqProducer.class.getName());

    /**
     * Selects the queue by the hash of the key, so that the messages of the same key share a
     * queue (and therefore keep their order).
     */
    private static final MessageQueueSelector QUEUE_SELECTOR = new MessageQueueSelector() {
        @Override
        public MessageQueue select(List<MessageQueue> mqs, Message msg, Object arg) {
            int index = (((String) arg).hashCode() & 0x7fffffff) % mqs.size();
            return mqs.get(index);
        }
    };

    private final DefaultMQProducer producer;

    private final RocketMqOptions options;

    private final String separator;

    /**
     * @param options the options of the implementation
     */
    public RocketMqProducer(RocketMqOptions options) {
        this.options = options;
        this.separator = options.topicSeparator();
        this.producer = buildProducer(options);
        LOG.info("the RocketMQ producer is created: nameServer=" + options.namesrv()
                + " group=" + options.producerGroup("cdc-capture")
                + " tls=" + options.tls()
                + " sendTimeoutMs=" + options.sendTimeoutMs());
    }

    /**
     * Create and start the producer.
     *
     * @param options the options of the implementation
     * @return the started producer
     */
    public static DefaultMQProducer buildProducer(RocketMqOptions options) {
        DefaultMQProducer producer =
                new DefaultMQProducer(options.producerGroup("cdc-capture"), RocketMqAcl.build(options));
        producer.setNamesrvAddr(options.namesrv());
        producer.setInstanceName(options.instanceName(options.clientId("cdc-capture")));
        producer.setSendMsgTimeout(options.sendTimeoutMs());
        producer.setRetryTimesWhenSendFailed(options.retryTimes());
        producer.setUseTLS(options.tls());
        try {
            producer.start();
        } catch (MQClientException e) {
            throw new IllegalStateException("failed to start the RocketMQ producer: " + e.getMessage(), e);
        }
        return producer;
    }

    @Override
    public void send(MqMessage message) throws Exception {
        if (message == null || message.getTopic() == null) {
            throw new IllegalArgumentException("message/topic must not be null");
        }
        String topic = RocketMqTopics.physical(message.getTopic(), separator);
        Message msg = new Message(topic, message.getValue() == null ? new byte[0] : message.getValue());
        String key = message.getKey();
        if (key != null && !key.isEmpty()) {
            msg.setKeys(key);
        }
        // The properties have to be set before the message is sent
        if (message.getHeaders() != null) {
            for (Map.Entry<String, String> e : message.getHeaders().entrySet()) {
                String name = e.getKey();
                String value = e.getValue();
                if (name == null || name.isBlank() || value == null || value.isBlank()) {
                    // The client rejects a property whose name or value is blank
                    continue;
                }
                msg.putUserProperty(name, value);
            }
        }

        if (key != null && !key.isEmpty()) {
            producer.send(msg, QUEUE_SELECTOR, key);
        } else {
            // Without a key the order of the messages does not matter, so any queue will do
            producer.send(msg);
        }
    }

    @Override
    public void flush() {
        // The send is synchronous: the message is already stored on the broker when it returns
    }

    @Override
    public void close() {
        try {
            producer.shutdown();
        } catch (Exception e) {
            LOG.warning("failed to shut the RocketMQ producer down: " + e.getMessage());
        }
    }

    /**
     * @return the underlying producer, for tests
     */
    public DefaultMQProducer rawProducer() {
        return producer;
    }

    /**
     * @return the options of the implementation
     */
    public RocketMqOptions options() {
        return options;
    }
}
