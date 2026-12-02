package com.dyrnq.cdc.mq.redis;

import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.MqProvider;

/**
 * Provider of the Redis Streams implementation.
 *
 * <p>The options are the ones of {@link RedisOptions}, they are read from the options namespace
 * of the application ({@code cdc.capture.mq.options.*} /
 * {@code cdc.sink.mq.options.*}).
 */
public class RedisMqProvider implements MqProvider {

    /**
     * The type of the implementation in the configuration.
     */
    public static final String TYPE = "redis";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public MqProducer createProducer(MqContext context) {
        return new RedisMqProducer(new RedisOptions(context.options()));
    }

    @Override
    public MqConsumer createConsumer(MqContext context) {
        return new RedisMqConsumer(new RedisOptions(context.options()), context.groupId());
    }
}
