package com.dyrnq.cdc.spi.mq;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Registry of the message queues: it discovers the implementations with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.mq.MqProvider}; the shaded jar merges those files,
 * so a jar that is added to the classpath contributes its own entry.
 *
 * <p>No implementation is built in: they are all add-on jars (Kafka, the Redis Streams, RocketMQ,
 * ...) that are dropped into the {@code lib/} directory of the application.
 */
public final class MqFactory {

    private static final Logger LOG = Logger.getLogger(MqFactory.class.getName());

    /**
     * The hint that tells where the implementation of the message queue comes from: no
     * implementation is built in, they are all add-on jars.
     */
    private static final String ADD_ON_HINT = " No implementation of the message queue is built in: the"
            + " implementation is an add-on jar that has to be put into the lib/ directory of the"
            + " application (cdc-mq-kafka.jar for kafka, cdc-mq-redis.jar for redis,"
            + " cdc-mq-rocketmq.jar for rocketmq).";

    private static final Map<String, MqProvider> PROVIDERS = load();

    private MqFactory() {}

    /**
     * @return the types of the message queues that are on the classpath
     */
    public static Set<String> types() {
        return PROVIDERS.keySet();
    }

    /**
     * Looks up the provider of a type.
     *
     * @param type the type of the message queue, e.g. {@code kafka}
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static MqProvider provider(String type) {
        String key = normalize(type);
        if (key.isEmpty()) {
            throw new IllegalArgumentException("No message queue is configured: the type of the message queue"
                    + " (cdc.capture.mq.type / cdc.sink.mq.type) is required." + ADD_ON_HINT);
        }
        MqProvider provider = PROVIDERS.get(key);
        if (provider == null) {
            throw new IllegalArgumentException(
                    "Unknown MQ type '" + type + "', the known ones are: " + types() + "." + ADD_ON_HINT);
        }
        return provider;
    }

    /**
     * Creates the producer of a type.
     *
     * @param type    the type of the message queue, e.g. {@code kafka}
     * @param context the context of the producer
     * @return the producer
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the producer
     */
    public static MqProducer createProducer(String type, MqContext context) {
        MqProvider provider = provider(type);
        try {
            MqProducer producer = provider.createProducer(context);
            if (producer == null) {
                throw new IllegalStateException(
                        "The MQ provider " + provider.getClass().getName() + " returned no producer");
            }
            return producer;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to create the producer '" + type + "' with "
                            + provider.getClass().getName() + ": " + e.getMessage(),
                    e);
        }
    }

    /**
     * Creates the consumer of a type.
     *
     * @param type    the type of the message queue, e.g. {@code kafka}
     * @param context the context of the consumer
     * @return the consumer
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the consumer
     */
    public static MqConsumer createConsumer(String type, MqContext context) {
        MqProvider provider = provider(type);
        try {
            MqConsumer consumer = provider.createConsumer(context);
            if (consumer == null) {
                throw new IllegalStateException(
                        "The MQ provider " + provider.getClass().getName() + " returned no consumer");
            }
            return consumer;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to create the consumer '" + type + "' with "
                            + provider.getClass().getName() + ": " + e.getMessage(),
                    e);
        }
    }

    private static Map<String, MqProvider> load() {
        Map<String, MqProvider> map = new LinkedHashMap<>();
        try {
            for (MqProvider provider : ServiceLoader.load(MqProvider.class, MqProvider.class.getClassLoader())) {
                String type = normalize(provider.type());
                MqProvider previous = map.put(type, provider);
                if (previous != null) {
                    throw new IllegalStateException("Two MQ providers claim the type '" + type + "': "
                            + previous.getClass().getName() + " and "
                            + provider.getClass().getName());
                }
            }
        } catch (ServiceConfigurationError e) {
            LOG.log(Level.SEVERE, "An MQ provider could not be loaded, it is ignored", e);
        }
        LOG.info("The message queues on the classpath: " + map.keySet());
        return Collections.unmodifiableMap(map);
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
