package com.dyrnq.cdc.ha.redis.election;

import com.dyrnq.cdc.ha.redis.RedisClients;
import com.dyrnq.cdc.ha.redis.RedisKeys;
import com.dyrnq.cdc.ha.redis.RedisOptions;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorContext;
import com.dyrnq.cdc.spi.ha.LeaderElectorProvider;

/**
 * Provider of the leader election that uses a lock in Redis.
 *
 * <p>Options:
 * <ul>
 *     <li>{@code host} — the address of the Redis (default {@code 127.0.0.1})</li>
 *     <li>{@code port} — the port of the Redis (default {@code 6379})</li>
 *     <li>{@code auth} — the password of the {@code AUTH} command (default: none)</li>
 *     <li>{@code username} — the name of the ACL user (default: none)</li>
 *     <li>{@code database} — the index of the database (default {@code 0})</li>
 *     <li>{@code timeout-ms} — how long an operation waits for the Redis (default {@code 5000})</li>
 *     <li>{@code key-prefix} — the prefix of the keys, it isolates the deployments that share one
 *         Redis (default: none)</li>
 *     <li>{@code lease-ms} — how long the lock survives without a renewal; it bounds the failover
 *         of the election (default {@code 10000})</li>
 * </ul>
 *
 * <p>The key of the lock is not an option: it is the name of the lock
 * ({@code cdc.capture.ha.lock-name}), which is the contract level name of the resource that is
 * competed for.
 */
public class RedisLeaderElectorProvider implements LeaderElectorProvider {

    /**
     * The type of the election in the configuration.
     */
    public static final String TYPE = "redis";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public LeaderElector create(LeaderElectorContext context) {
        RedisOptions options = RedisOptions.from(context.options());
        String key = RedisKeys.lockKey(context.lockName());
        return new RedisLeaderElector(
                RedisClients.createPool(options), options.key(key), options.instance(), options.leaseMs());
    }
}
