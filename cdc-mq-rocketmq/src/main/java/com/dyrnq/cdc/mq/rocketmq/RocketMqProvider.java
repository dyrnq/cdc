package com.dyrnq.cdc.mq.rocketmq;

import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.MqProvider;

/**
 * Provider of the RocketMQ implementation.
 *
 * <p>The options are the ones of {@link RocketMqOptions}, they are read from the options
 * namespace of the application ({@code cdc.capture.mq.options.*} /
 * {@code cdc.sink.mq.options.*}).
 */
public class RocketMqProvider implements MqProvider {

    /**
     * The type of the implementation in the configuration.
     */
    public static final String TYPE = "rocketmq";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public MqProducer createProducer(MqContext context) {
        return new RocketMqProducer(new RocketMqOptions(context.options()));
    }

    @Override
    public MqConsumer createConsumer(MqContext context) {
        return new RocketMqConsumer(new RocketMqOptions(context.options()), context);
    }
}
