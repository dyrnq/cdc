package com.dyrnq.cdc.spi.ha;

/**
 * Provider of a leader election: the Java SPI entry point of the election.
 *
 * <p>An implementation is a public class with a public no-argument constructor, registered in
 * {@code META-INF/services/com.dyrnq.cdc.spi.ha.LeaderElectorProvider}:
 * <pre>{@code
 * public class ZookeeperLeaderElectorProvider implements LeaderElectorProvider {
 *     public String type() {
 *         return "zookeeper";
 *     }
 *
 *     public LeaderElector create(LeaderElectorContext context) {
 *         return new ZookeeperLeaderElector(context.lockName(), context.options());
 *     }
 * }
 * }</pre>
 *
 * <p>The provider itself is stateless; the election it creates is not.
 */
public interface LeaderElectorProvider {

    /**
     * The type of the election, as it is written in the configuration
     * ({@code cdc.capture.ha.elector}).
     *
     * @return the type, in lower case
     */
    String type();

    /**
     * Creates the election.
     *
     * @param context the context of the capture job (the source, the name of the lock, the options)
     * @return the election; it is never {@code null}
     * @throws Exception when the election cannot be created (e. the options are wrong or the
     *         election service is not reachable)
     */
    LeaderElector create(LeaderElectorContext context) throws Exception;
}
