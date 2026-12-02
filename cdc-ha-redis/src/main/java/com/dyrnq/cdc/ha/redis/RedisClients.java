package com.dyrnq.cdc.ha.redis;

import com.dyrnq.cdc.tls.TlsMaterial;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * The factory of the Redis connection pool.
 *
 * <p>The pool is bounded: the capture only runs a handful of commands against the Redis (the
 * offset write, the lease of the election), so a small pool is enough and the number of the
 * connections stays predictable.
 */
public final class RedisClients {

    /**
     * The number of the connections of the pool.
     */
    private static final int MAX_TOTAL = 4;

    private RedisClients() {}

    /**
     * Create the connection pool.
     *
     * @param options the options of the implementation
     * @return the pool
     */
    public static JedisPool createPool(RedisOptions options) {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(MAX_TOTAL);
        config.setMaxIdle(MAX_TOTAL);
        config.setMinIdle(0);
        config.setTestOnBorrow(true);
        config.setTestWhileIdle(true);
        config.setMaxWaitMillis(options.timeoutMs());

        DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis(options.timeoutMs())
                .socketTimeoutMillis(options.timeoutMs())
                .database(options.database());
        String username = options.username();
        String password = options.auth();
        if (!username.isEmpty()) {
            builder.user(username);
        }
        if (!password.isEmpty()) {
            builder.password(password);
        }
        if (options.tls()) {
            TlsMaterial material = TlsMaterial.of(
                    options.tlsCaFile(), options.tlsCertFile(), options.tlsKeyFile(), options.tlsVerifyHostname());
            builder.ssl(true);
            builder.sslSocketFactory(material.socketFactory());
            builder.sslParameters(material.parameters());
        }

        return new JedisPool(config, new HostAndPort(options.host(), options.port()), builder.build());
    }
}
