package com.dyrnq.cdc.ha.redis;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the Redis implementations of the HA mode.
 *
 * <p>They are read from the free form option namespaces of the capture
 * ({@code cdc.capture.offset-options.*} for the offset storage and
 * {@code cdc.capture.ha.options.*} for the election), so the same keys mean the same thing in
 * both implementations:
 *
 * <table>
 *     <caption>The options</caption>
 *     <tr><th>key</th><th>default</th><th>meaning</th></tr>
 *     <tr><td>{@code host}</td><td>{@code 127.0.0.1}</td>
 *         <td>the address of the Redis</td></tr>
 *     <tr><td>{@code port}</td><td>{@code 6379}</td>
 *         <td>the port of the Redis</td></tr>
 *     <tr><td>{@code auth}</td><td>(none)</td>
 *         <td>the password of the {@code AUTH} command</td></tr>
 *     <tr><td>{@code username}</td><td>(none)</td>
 *         <td>the name of the ACL user (with it the {@code AUTH} takes a user and a
 *             password)</td></tr>
 *     <tr><td>{@code database}</td><td>{@code 0}</td>
 *         <td>the index of the database</td></tr>
 *     <tr><td>{@code timeout-ms}</td><td>{@code 5000}</td>
 *         <td>how long an operation waits for the Redis</td></tr>
 *     <tr><td>{@code key-prefix}</td><td>(none)</td>
 *         <td>the prefix of the keys; it isolates the deployments that share one Redis</td></tr>
 *     <tr><td>{@code key}</td><td>{@code cdc:offset:<sourceId>}</td>
 *         <td>the key of the hash that holds the offset (the offset storage only)</td></tr>
 *     <tr><td>{@code lease-ms}</td><td>{@code 10000}</td>
 *         <td>how long the lock of the election survives without a renewal; it bounds the
 *             failover of the election (the election only)</td></tr>
 *     <tr><td>{@code tls}</td><td>{@code false}</td>
 *         <td>the connection is encrypted</td></tr>
 *     <tr><td>{@code tls-ca-file}</td><td>(the truststore of the JVM)</td>
 *         <td>the PEM file of the certificate of the authority that signed the certificate of
 *             the server</td></tr>
 *     <tr><td>{@code tls-cert-file}</td><td>(none)</td>
 *         <td>the PEM file of the certificate of the client, for a mutual TLS</td></tr>
 *     <tr><td>{@code tls-key-file}</td><td>(none)</td>
 *         <td>the PEM file of the private key of the client (PKCS#8)</td></tr>
 *     <tr><td>{@code tls-verify-hostname}</td><td>{@code true}</td>
 *         <td>the name of the host has to match the certificate of the server</td></tr>
 * </table>
 */
public final class RedisOptions {

    /**
     * The default address of the Redis.
     */
    public static final String DEFAULT_HOST = "127.0.0.1";

    /**
     * The default port of the Redis.
     */
    public static final int DEFAULT_PORT = 6379;

    /**
     * The default timeout of an operation (ms).
     */
    public static final int DEFAULT_TIMEOUT_MS = 5_000;

    /**
     * The default lease of the election (ms).
     */
    public static final int DEFAULT_LEASE_MS = 10_000;

    private final String host;

    private final int port;

    private final String auth;

    private final String username;

    private final int database;

    private final int timeoutMs;

    private final String keyPrefix;

    private final long leaseMs;

    private final boolean tls;

    private final String tlsCaFile;

    private final String tlsCertFile;

    private final String tlsKeyFile;

    private final boolean tlsVerifyHostname;

    private RedisOptions(
            String host,
            int port,
            String auth,
            String username,
            int database,
            int timeoutMs,
            String keyPrefix,
            long leaseMs,
            boolean tls,
            String tlsCaFile,
            String tlsCertFile,
            String tlsKeyFile,
            boolean tlsVerifyHostname) {
        this.host = host;
        this.port = port;
        this.auth = auth;
        this.username = username;
        this.database = database;
        this.timeoutMs = timeoutMs;
        this.keyPrefix = keyPrefix;
        this.leaseMs = leaseMs;
        this.tls = tls;
        this.tlsCaFile = tlsCaFile;
        this.tlsCertFile = tlsCertFile;
        this.tlsKeyFile = tlsKeyFile;
        this.tlsVerifyHostname = tlsVerifyHostname;
    }

    /**
     * Reads the options of an implementation.
     *
     * @param options the options of the implementation; {@code null} means "all defaults"
     * @return the options
     */
    public static RedisOptions from(SpiOptions options) {
        SpiOptions o = options == null ? SpiOptions.of(null) : options;
        String host = o.getAny(DEFAULT_HOST, "host");
        if (host == null || host.isBlank()) {
            host = DEFAULT_HOST;
        }
        int port = positive(o.getInt("port", DEFAULT_PORT), "port");
        int database = o.getInt("database", 0);
        if (database < 0) {
            throw new IllegalArgumentException("The option 'database' must not be negative, but it is " + database);
        }
        int timeout = positive(o.getInt("timeout-ms", DEFAULT_TIMEOUT_MS), "timeout-ms");
        long lease = positive(o.getLong("lease-ms", DEFAULT_LEASE_MS), "lease-ms");
        String prefix = o.getAny("", "key-prefix", "keyPrefix");
        return new RedisOptions(
                host.trim(),
                port,
                o.getAny("", "auth", "auth-password"),
                o.getAny("", "username"),
                database,
                timeout,
                prefix == null ? "" : prefix,
                lease,
                o.getBoolean("tls", false),
                o.getAny("", "tls-ca-file", "tlsCaFile"),
                o.getAny("", "tls-cert-file", "tlsCertFile"),
                o.getAny("", "tls-key-file", "tlsKeyFile"),
                o.getBoolean("tls-verify-hostname", true));
    }

    /**
     * @return the address of the Redis
     */
    public String host() {
        return host;
    }

    /**
     * @return the port of the Redis
     */
    public int port() {
        return port;
    }

    /**
     * @return the password of the {@code AUTH} command, empty when there is none
     */
    public String auth() {
        return auth;
    }

    /**
     * @return the name of the ACL user, empty when there is none
     */
    public String username() {
        return username;
    }

    /**
     * @return the index of the database
     */
    public int database() {
        return database;
    }

    /**
     * @return the timeout of an operation (ms)
     */
    public int timeoutMs() {
        return timeoutMs;
    }

    /**
     * @return the prefix of the keys, empty when there is none
     */
    public String keyPrefix() {
        return keyPrefix;
    }

    /**
     * @return the lease of the election (ms)
     */
    public long leaseMs() {
        return leaseMs;
    }

    /**
     * @return whether the connection is encrypted
     */
    public boolean tls() {
        return tls;
    }

    /**
     * @return the PEM file of the certificate of the authority, empty when the truststore of the
     *     JVM is used
     */
    public String tlsCaFile() {
        return tlsCaFile;
    }

    /**
     * @return the PEM file of the certificate of the client, empty when there is none
     */
    public String tlsCertFile() {
        return tlsCertFile;
    }

    /**
     * @return the PEM file of the private key of the client, empty when there is none
     */
    public String tlsKeyFile() {
        return tlsKeyFile;
    }

    /**
     * @return whether the name of the host has to match the certificate of the server
     */
    public boolean tlsVerifyHostname() {
        return tlsVerifyHostname;
    }

    /**
     * A key of the Redis, with the prefix of the deployment.
     *
     * @param key the key, e.g. {@code cdc:offset:10.0.0.9:3306}
     * @return the key with the prefix
     */
    public String key(String key) {
        return keyPrefix + key;
    }

    /**
     * The identity of the place where the keys live: the address of the Redis and the namespace of
     * its keys.
     *
     * <p>It tells the election and the offset storage whether they talk to the same Redis and use
     * the same keys: the lock of the election can only be checked by the storage when they do.
     *
     * @return the identity of the place where the keys live
     */
    public String instance() {
        return host + ":" + port + "/" + database + "#" + keyPrefix;
    }

    private static int positive(int value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException("The option '" + key + "' must be positive, but it is " + value);
        }
        return value;
    }

    private static long positive(long value, String key) {
        if (value <= 0) {
            throw new IllegalArgumentException("The option '" + key + "' must be positive, but it is " + value);
        }
        return value;
    }

    @Override
    public String toString() {
        return "host=" + host + " port=" + port + " database=" + database + " timeoutMs=" + timeoutMs + " keyPrefix="
                + keyPrefix + " leaseMs=" + leaseMs + " tls=" + tls;
    }
}
