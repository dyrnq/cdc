package com.dyrnq.cdc.spi.sink;

/**
 * Provider of a landing implementation: the Java SPI entry point of the destination.
 *
 * <p>An implementation is a public class with a public no-argument constructor, registered in
 * {@code META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider}:
 *
 * <pre>{@code
 * public class EsSinkProvider implements SinkProvider {
 *     public String type() {
 *         return "es";
 *     }
 *
 *     public SinkWriter createWriter(SinkContext context) {
 *         return new EsSinkWriter(context);
 *     }
 * }
 * }</pre>
 *
 * <p>The provider itself is stateless, the writer it creates is not.
 */
public interface SinkProvider {

    /**
     * The type of the implementation, as it is written in the configuration
     * ({@code cdc.sink.sink.type}).
     *
     * @return the type, in lower case
     */
    String type();

    /**
     * Creates the writer.
     *
     * @param context the context (the consumer group, the subscribed topics, the options)
     * @return the writer; it is never {@code null}
     * @throws Exception when the writer cannot be created (e.g. the options are wrong or the
     *         destination is not reachable)
     */
    SinkWriter createWriter(SinkContext context) throws Exception;

    /**
     * Checks the options of the landing, without creating the writer.
     *
     * <p>The check is made on the thread that starts the sink: a wrong configuration (a required
     * option that is missing, a value that is not a number) is not a transient failure, and the
     * process has to stop and say what is wrong. A sink whose landing cannot be created because
     * of a wrong option would otherwise stay up and consume nothing.
     *
     * <p>The check must not touch the destination: the destination can be down when the sink
     * starts, and that is a transient failure that the sink waits for.
     *
     * <p>The default implementation checks nothing: an implementation whose options can be wrong
     * implements it.
     *
     * @param context the context (the consumer group, the subscribed topics, the options)
     * @throws IllegalArgumentException when an option is missing or wrong
     */
    default void validate(SinkContext context) throws IllegalArgumentException {
        // nothing to check by default
    }
}
