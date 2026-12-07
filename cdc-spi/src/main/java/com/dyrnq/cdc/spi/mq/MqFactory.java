package com.dyrnq.cdc.spi.mq;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import com.dyrnq.cdc.spi.SpiProviders;

/**
 * Registry of the message queues: it discovers the implementations with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.mq.MqProvider}; the shaded jar merges those files,
 * so a jar that is added to the classpath contributes its own entry.
 *
 * <p>No implementation is built in: they are all add-on jars (Kafka, the Redis Streams, RocketMQ,
 * ...) that are dropped into the {@code lib/} directory of the application. The distribution of the
 * release puts all of them there, so the type of the message queue is the only thing to name.
 */
public final class MqFactory {

    /**
     * The hint that tells where an implementation comes from when the classpath holds none: no
     * implementation is built in, they are all add-on jars.
     */
    private static final String ADD_ON_HINT = "No implementation of the message queue is built in:"
            + " they are add-on jars that have to be put into the lib/ directory of the application"
            + " (cdc-mq-kafka.jar for kafka, cdc-mq-redis.jar for redis, cdc-mq-rocketmq.jar for"
            + " rocketmq).";

    /**
     * The types that are used as the example in the guidance, in that order: the example does not
     * depend on the order of the discovery when one of them is on the classpath.
     */
    private static final List<String> PREFERRED_TYPES = List.of("kafka", "redis", "rocketmq");

    private static final Map<String, MqProvider> PROVIDERS =
            SpiProviders.load(MqProvider.class, MqProvider::type, "message queues");

    private MqFactory() {}

    /**
     * @return the types of the message queues that are on the classpath
     */
    public static Set<String> types() {
        return PROVIDERS.keySet();
    }

    /**
     * The hint that tells what the classpath holds: the implementations that are there are the
     * ones the configuration can name.
     *
     * @return the hint
     */
    private static String classpathHint() {
        if (PROVIDERS.isEmpty()) {
            return ADD_ON_HINT;
        }
        return "The types that are on the classpath are: " + types() + ".";
    }

    /**
     * The type that is used as the example in the guidance: a well known one when the classpath
     * holds it, the first implementation of the classpath otherwise.
     *
     * @return the example type
     */
    private static String exampleType() {
        for (String preferred : PREFERRED_TYPES) {
            if (PROVIDERS.containsKey(preferred)) {
                return preferred;
            }
        }
        for (String type : PROVIDERS.keySet()) {
            return type;
        }
        return "redis";
    }

    /**
     * The rule that the two sides of a pipeline share: the capture publishes the changes and the
     * sink reads them back. They must name the same queue and reach the same broker, and their
     * environment must be the same too: it decides the namespace of the topics.
     *
     * @return the rule
     */
    private static String agreementHint() {
        return "The capture publishes the changes and the sink reads them back: the two must name the"
                + " same queue (the same mq.type) and reach the same broker. The environment must be"
                + " the same too (cdc.capture.mq.env / cdc.sink.mq.env): it decides the namespace of"
                + " the topics (flink.<db>.<table> in PROD, flink.test.<db>.<table> in TEST).";
    }

    /**
     * The guidance that tells the operator what to do when the type of the message queue is not
     * set: it names the key that is empty, the two places where it can be set, and the types that
     * the classpath holds.
     *
     * @param configKey the key of the type in the configuration, e.g. {@code cdc.capture.mq.type}
     * @return the message
     */
    public static String missingTypeMessage(String configKey) {
        if (configKey == null || configKey.isBlank()) {
            // The caller does not know which key holds the type: every key is named.
            return "No message queue is configured: the type of the message queue is required."
                    + " Set it in the configuration of the application (cdc.capture.mq.type for the"
                    + " capture, cdc.sink.mq.type for the sink) or on the command line"
                    + " (--cdc.capture.mq.type=redis).\n"
                    + agreementHint()
                    + "\n"
                    + classpathHint();
        }
        String example = exampleType();
        StringBuilder sb = new StringBuilder();
        sb.append("No message queue is configured: the key ")
                .append(configKey)
                .append(" is empty.")
                .append("\n")
                .append("Set it to the type of the message queue, e.g. ")
                .append(example)
                .append(".")
                .append("\n")
                .append("In the configuration file of the application (conf/app.yml next to the")
                .append(" application in the distribution):")
                .append("\n")
                .append(yamlSnippet(configKey, example))
                .append("or on the command line:")
                .append("\n")
                .append("    --")
                .append(configKey)
                .append("=")
                .append(example)
                .append("\n")
                .append(agreementHint())
                .append("\n")
                .append(classpathHint());
        return sb.toString();
    }

    /**
     * The snippet of the configuration file that sets a key, e.g. for
     * {@code cdc.capture.mq.type}:
     *
     * <pre>
     * cdc:
     *   capture:
     *     mq:
     *       type: redis
     * </pre>
     *
     * @param configKey the key, e.g. {@code cdc.capture.mq.type}
     * @param value     the value of the key
     * @return the snippet
     */
    private static String yamlSnippet(String configKey, String value) {
        String[] parts = configKey.split("\\.");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            sb.append("  ".repeat(i)).append(parts[i]);
            sb.append(i == parts.length - 1 ? ": " + value : ":");
            sb.append("\n");
        }
        return sb.toString();
    }

    /**
     * Looks up the provider of a type.
     *
     * @param type the type of the message queue, e.g. {@code kafka}
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static MqProvider provider(String type) {
        return provider(type, null);
    }

    /**
     * Looks up the provider of a type, with the key of the configuration that holds the type.
     *
     * <p>The key is what makes the guidance of a missing type actionable: it names the key that
     * is empty, instead of listing the keys of every application.
     *
     * @param type      the type of the message queue, e.g. {@code kafka}
     * @param configKey the key of the type in the configuration, e.g. {@code cdc.capture.mq.type};
     *                  null when the caller does not know it
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static MqProvider provider(String type, String configKey) {
        String key = normalize(type);
        if (key.isEmpty()) {
            throw new IllegalArgumentException(missingTypeMessage(configKey));
        }
        MqProvider provider = PROVIDERS.get(key);
        if (provider == null) {
            String known = PROVIDERS.isEmpty()
                    ? "no implementation of the message queue is on the classpath. " + ADD_ON_HINT
                    : "the known ones are: " + types() + ".";
            throw new IllegalArgumentException("Unknown MQ type '" + type + "', " + known);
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
        return createProducer(type, context, null);
    }

    /**
     * Creates the producer of a type, with the key of the configuration that holds the type.
     *
     * @param type      the type of the message queue, e.g. {@code kafka}
     * @param context   the context of the producer
     * @param configKey the key of the type in the configuration, e.g. {@code cdc.capture.mq.type}
     * @return the producer
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the producer
     */
    public static MqProducer createProducer(String type, MqContext context, String configKey) {
        MqProvider provider = provider(type, configKey);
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
        return createConsumer(type, context, null);
    }

    /**
     * Creates the consumer of a type, with the key of the configuration that holds the type.
     *
     * @param type      the type of the message queue, e.g. {@code kafka}
     * @param context   the context of the consumer
     * @param configKey the key of the type in the configuration, e.g. {@code cdc.sink.mq.type}
     * @return the consumer
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the consumer
     */
    public static MqConsumer createConsumer(String type, MqContext context, String configKey) {
        MqProvider provider = provider(type, configKey);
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

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
