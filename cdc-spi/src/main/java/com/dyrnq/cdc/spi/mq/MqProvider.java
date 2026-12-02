package com.dyrnq.cdc.spi.mq;

/**
 * Provider of an MQ implementation: the Java SPI entry point of the message queue.
 *
 * <p>An implementation is a public class with a public no-argument constructor, registered in
 * {@code META-INF/services/com.dyrnq.cdc.spi.mq.MqProvider}:
 * <pre>{@code
 * public class RocketMqProvider implements MqProvider {
 *     public String type() {
 *         return "rocketmq";
 *     }
 *
 *     public MqProducer createProducer(MqContext context) {
 *         return new RocketMqProducer(context);
 *     }
 *
 *     public MqConsumer createConsumer(MqContext context) {
 *         return new RocketMqConsumer(context);
 *     }
 * }
 * }</pre>
 *
 * <p>The provider itself is stateless; the producer and the consumer it creates are not.
 */
public interface MqProvider {

    /**
     * The type of the implementation, as it is written in the configuration
     * ({@code cdc.capture.mq.type} / {@code cdc.sink.mq.type}).
     *
     * @return the type, in lower case
     */
    String type();

    /**
     * Creates the producer.
     *
     * @param context the context (the environment, the options of the implementation)
     * @return the producer; it is never {@code null}
     * @throws Exception when the producer cannot be created (e.g. the options are wrong or the
     *         broker is not reachable)
     */
    MqProducer createProducer(MqContext context) throws Exception;

    /**
     * Creates the consumer.
     *
     * @param context the context (the group, the subscribed topics, the options)
     * @return the consumer; it is never {@code null}
     * @throws Exception when the consumer cannot be created (e.g. the options are wrong or the
     *         broker is not reachable)
     */
    MqConsumer createConsumer(MqContext context) throws Exception;
}
