package com.dyrnq.cdc.spi.mq;

/**
 * Message producer SPI.
 *
 * <p>Implementations must guarantee that messages with the same key enter the same
 * partition in delivery order (the Kafka implementation uses the primary key as the
 * record key).
 */
public interface MqProducer extends AutoCloseable {

    /**
     * Deliver one message.
     *
     * @param message the message
     * @throws Exception if the delivery fails
     */
    void send(MqMessage message) throws Exception;

    /**
     * Flush all the buffered messages out.
     *
     * @throws Exception if the flush fails
     */
    void flush() throws Exception;

    @Override
    void close() throws Exception;
}
