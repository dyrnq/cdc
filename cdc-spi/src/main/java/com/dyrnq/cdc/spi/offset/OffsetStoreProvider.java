package com.dyrnq.cdc.spi.offset;

/**
 * Provider of an offset storage: the Java SPI entry point of the offset storage.
 *
 * <p>An implementation is a public class with a public no-argument constructor, registered in
 * {@code META-INF/services/com.dyrnq.cdc.spi.offset.OffsetStoreProvider}:
 * <pre>{@code
 * public class ZookeeperOffsetStoreProvider implements OffsetStoreProvider {
 *     public String type() {
 *         return "zookeeper";
 *     }
 *
 *     public OffsetStore create(OffsetStoreContext context) {
 *         return new ZookeeperOffsetStore(context.sourceId(), context.options());
 *     }
 * }
 * }</pre>
 *
 * <p>The provider itself is stateless; the storage it creates is not.
 */
public interface OffsetStoreProvider {

    /**
     * The type of the storage, as it is written in the configuration
     * ({@code cdc.capture.offset-store}).
     *
     * @return the type, in lower case
     */
    String type();

    /**
     * Creates the storage.
     *
     * @param context the context of the capture job (the source, the options of the storage)
     * @return the storage; it is never {@code null}
     * @throws Exception when the storage cannot be created (e.g. the options are wrong or the
     *         storage is not reachable)
     */
    OffsetStore create(OffsetStoreContext context) throws Exception;
}
