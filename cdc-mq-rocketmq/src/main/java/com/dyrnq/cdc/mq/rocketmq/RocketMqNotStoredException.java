package com.dyrnq.cdc.mq.rocketmq;

/**
 * The broker did not store the message.
 *
 * <p>The send of RocketMQ is synchronous, but the broker can answer that it took the message and
 * did not store it: the master did not flush it to the disk in time
 * ({@code FLUSH_DISK_TIMEOUT}), or it did not wait for the slave ({@code FLUSH_SLAVE_TIMEOUT},
 * {@code SLAVE_NOT_AVAILABLE}). Such a message is lost when the master dies, and the client does
 * not send it again (the option {@code retryAnotherBrokerWhenNotStoreOK} of the client is off by
 * default).
 *
 * <p>The delivery is therefore a failure: the batch is sent again by the publisher, and the offset
 * does not move past it. The message is then delivered twice instead of being lost.
 */
public class RocketMqNotStoredException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message the reason why the message was not stored
     */
    public RocketMqNotStoredException(String message) {
        super(message);
    }
}
