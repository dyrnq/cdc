package com.dyrnq.cdc.mq.redis;

import com.dyrnq.cdc.tls.TlsMaterial;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * The factory of the Redis connection pool.
 *
 * <p>The pool is shared by the producer and the consumer of one application: every command
 * takes a connection from it and gives it back, so that the number of the connections stays
 * bounded by the size of the pool.
 */
final class RedisClients {

    /**
     * The number of the connections of the pool.
     */
    private static final int MAX_TOTAL = 8;

    /**
     * The margin between the timeout of a command and the timeout of a blocking read.
     *
     * <p>A blocking read (the {@code XREADGROUP} with a timeout) must not be cut off by the
     * socket timeout, otherwise the read would fail instead of returning an empty batch.
     */
    private static final int BLOCKING_MARGIN_MS = 30_000;

    private RedisClients() {}

    /**
     * Create the connection pool.
     *
     * @param options the options of the implementation
     * @return the pool
     */
    static JedisPool createPool(RedisOptions options) {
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
                .blockingSocketTimeoutMillis(options.timeoutMs() + BLOCKING_MARGIN_MS)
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
