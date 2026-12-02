package com.dyrnq.cdc.mq.kafka;

import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqContext;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.MqProvider;

/**
 * Provider of the Kafka implementation.
 *
 * <p>The options are the ones of {@link KafkaOptions}, they are read from the options
 * namespace of the application ({@code cdc.capture.mq.options.*} /
 * {@code cdc.sink.mq.options.*}).
 */
public class KafkaMqProvider implements MqProvider {

    /**
     * The type of the implementation in the configuration.
     */
    public static final String TYPE = "kafka";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public MqProducer createProducer(MqContext context) {
        return new KafkaMqProducer(new KafkaOptions(context.options()));
    }

    @Override
    public MqConsumer createConsumer(MqContext context) {
        return new KafkaMqConsumer(new KafkaOptions(context.options()), context.groupId());
    }
}
