package com.dyrnq.cdc.ha.redis.offset;

import com.dyrnq.cdc.ha.redis.RedisClients;
import com.dyrnq.cdc.ha.redis.RedisKeys;
import com.dyrnq.cdc.ha.redis.RedisOptions;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreProvider;

/**
 * Provider of the shared offset storage that lives in Redis.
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
 *     <li>{@code key} — the key of the hash that holds the offset (default
 *         {@code cdc:offset:<sourceId>})</li>
 *     <li>{@code term-key} — the key that holds the token of the leadership (default
 *         {@code cdc:term:<sourceId>}): the token lives in a key of its own, so that it does not
 *         travel with the backup of the offset</li>
 * </ul>
 */
public class RedisOffsetStoreProvider implements OffsetStoreProvider {

    /**
     * The type of the storage in the configuration.
     */
    public static final String TYPE = "redis";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OffsetStore create(OffsetStoreContext context) {
        SpiOptions options = context.options();
        RedisOptions redisOptions = RedisOptions.from(options);
        String key = options.get("key", "");
        if (key == null || key.isBlank()) {
            key = RedisKeys.offsetKey(context.sourceId());
        }
        // The token of the leadership lives in a key of its own, so that it does not travel with
        // the backup of the offset.
        String termKey = options.get("term-key", "");
        if (termKey == null || termKey.isBlank()) {
            termKey = RedisKeys.termKey(context.sourceId());
        }
        return new RedisOffsetStore(
                RedisClients.createPool(redisOptions),
                redisOptions.key(key),
                redisOptions.key(termKey),
                context.sourceId(),
                redisOptions.instance());
    }
}
