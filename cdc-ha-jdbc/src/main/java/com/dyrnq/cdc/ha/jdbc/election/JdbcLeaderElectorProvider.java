package com.dyrnq.cdc.ha.jdbc.election;

import com.dyrnq.cdc.ha.jdbc.JdbcDrivers;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorContext;
import com.dyrnq.cdc.spi.ha.LeaderElectorProvider;

/**
 * Provider of the leader election (the advisory lock of a JDBC database).
 *
 * <p>Options:
 * <ul>
 *     <li>{@code url} — the JDBC URL of the database (default: the source MySQL)</li>
 *     <li>{@code username} / {@code password} — the account (default: the account of the source)</li>
 *     <li>{@code driver} — the JDBC driver to load, when it is not registered already (e.g.
 *         {@code org.postgresql.Driver})</li>
 *     <li>{@code lease-ms} — the lease of the leadership: how long the session of the lock may stay
 *         idle before the database closes it (default {@code 10000}). The session of a leader that
 *         is frozen is closed by the database, and the lock is released with it: that is what
 *         bounds the failover of a frozen leader</li>
 * </ul>
 *
 * <p>The database is the one of the URL, and its dialect (MySQL, PostgreSQL, ...) is detected from
 * it: the same options work with every database.
 */
public class JdbcLeaderElectorProvider implements LeaderElectorProvider {

    /**
     * The type of the election in the configuration.
     */
    public static final String TYPE = "jdbc";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public LeaderElector create(LeaderElectorContext context) {
        SpiOptions options = context.options();
        String url = options.getAny(context.jdbcUrl(), "url", "jdbc-url");
        String username = options.getAny(context.username(), "username", "user");
        String password = options.getAny(context.password(), "password");
        JdbcDrivers.load(options.get("driver"));
        // The lease of the leadership: the timeout of the idle session of the lock. It has to be
        // longer than the interval between two checks of the capture, otherwise the session of a
        // healthy leader would time out.
        long leaseMs = options.getLong("lease-ms", JdbcLeaderElector.DEFAULT_LEASE_MS);
        return new JdbcLeaderElector(url, username, password, context.lockName(), leaseMs);
    }
}
