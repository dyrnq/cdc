package com.dyrnq.cdc.mq.rocketmq;

import java.util.List;
import java.util.Map;
import java.util.logging.Logger;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;

/**
 * RocketMQ producer implementation.
 *
 * <p>Key configuration:
 * <ul>
 *     <li>the message key is the primary key of the row and a {@link MessageQueueSelector}
 *         puts the messages of the same key into the same queue: a queue is consumed in the
 *         order it was written, so the changes of a single row keep their order (the same
 *         guarantee the Kafka implementation gets from the partition of the record key);</li>
 *     <li>the send is synchronous, so the broker has answered when {@link #send(MqMessage)}
 *         returns - {@link #flush()} therefore has nothing left to do. The answer of the broker
 *         is checked: a message that it did not store (the disk was not flushed in time, the
 *         slave was not available) is a failure, and the batch is sent again;</li>
 *     <li>the headers of the message become the user properties of the RocketMQ message; the
 *         ones with an empty value are left out, because the client rejects a blank property.</li>
 *     <li><b>a message that the broker will never accept is told apart</b>: the message is bigger
 *         than the broker accepts (the client checks the size itself, with its own limit of
 *         4 MB), the client is not allowed to write to the topic. A retry cannot fix them, so
 *         they are reported as {@link UndeliverableMessageException} (with the message, so that
 *         the operator knows which record it is about) and the capture stops the delivery
 *         instead of retrying the batch for ever.</li>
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
        this(options, buildProducer(options));
    }

    /**
     * @param options  the options of the implementation
     * @param producer the producer, for the tests
     */
    RocketMqProducer(RocketMqOptions options, DefaultMQProducer producer) {
        this.options = options;
        this.separator = options.topicSeparator();
        this.producer = producer;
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
            check(send(message, msg, key));
        } else {
            // Without a key the order of the messages does not matter, so any queue will do
            check(send(message, msg));
        }
    }

    /**
     * Sends a message and tells the permanent failures apart.
     *
     * <p>The client and the broker refuse a message for good in a few cases only: the message is
     * bigger than the broker accepts (the client checks the size itself, with its own limit of
     * 4 MB), the client is not allowed to write to the topic. A retry cannot succeed, so the
     * failure is reported as an {@link UndeliverableMessageException} (with the message, so that
     * the operator knows which record it is about) and the capture stops the delivery instead of
     * retrying the batch for ever.
     *
     * <p>The other failures (the name server is down, the broker is unreachable, the send times
     * out) are the ordinary ones: the publisher retries them.
     *
     * @param message the message that is sent
     * @param msg     the message of the client
     * @param key     the key of the message
     * @return the answer of the broker
     * @throws Exception when the message was not delivered
     */
    private SendResult send(MqMessage message, Message msg, String key) throws Exception {
        try {
            return producer.send(msg, QUEUE_SELECTOR, key);
        } catch (MQClientException | MQBrokerException e) {
            if (RocketMqErrors.isPermanent(e)) {
                // The broker refused this message for good (it is too big, the client is not
                // allowed to write to the topic): a retry cannot succeed, so the message is
                // named and the capture is told that it has to stop.
                throw new UndeliverableMessageException(message, RocketMqErrors.reasonOf(e), e);
            }
            throw e;
        }
    }

    /**
     * Sends a message without a key and tells the permanent failures apart.
     *
     * @param message the message that is sent
     * @param msg     the message of the client
     * @return the answer of the broker
     * @throws Exception when the message was not delivered
     */
    private SendResult send(MqMessage message, Message msg) throws Exception {
        try {
            return producer.send(msg);
        } catch (MQClientException | MQBrokerException e) {
            if (RocketMqErrors.isPermanent(e)) {
                throw new UndeliverableMessageException(message, RocketMqErrors.reasonOf(e), e);
            }
            throw e;
        }
    }

    /**
     * Checks the status of a delivery.
     *
     * <p>The send is synchronous, so the broker has answered when it returns, but the answer can
     * be that the message was <b>not stored</b>: the master did not flush it to the disk in time
     * ({@code FLUSH_DISK_TIMEOUT}), or it did not wait for the slave ({@code FLUSH_SLAVE_TIMEOUT},
     * {@code SLAVE_NOT_AVAILABLE}). The message is then lost when the master dies, and the client
     * does not send it again (the option {@code retryAnotherBrokerWhenNotStoreOK} of the client is
     * off by default).
     *
     * <p>Such a delivery is a failure: the publisher sends the batch again, and the offset does
     * not move past it. The message is then delivered twice instead of being lost.
     *
     * @param result the result of the send
     * @throws RocketMqNotStoredException when the broker did not store the message
     */
    private static void check(SendResult result) {
        SendStatus status = result == null ? null : result.getSendStatus();
        if (status == SendStatus.SEND_OK) {
            return;
        }
        String detail = "the broker did not store the message (status=" + status
                + (result == null ? "" : ", msgId=" + result.getMsgId()) + ")";
        LOG.severe(detail);
        throw new RocketMqNotStoredException(detail);
    }

    @Override
    public void flush() {
        // The send is synchronous: the broker has answered when it returns, and a message that it
        // did not store is a failure of the send itself (see check()).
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
