package com.dyrnq.cdc.spi.ha;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The context a leader election is created in.
 *
 * <p>It carries everything an implementation may need that is not implementation specific: the
 * identity of the stream, the name of the resource that is competed for, the connection to the
 * source MySQL and the options of the implementation.
 */
public final class LeaderElectorContext {

    private final String sourceId;

    private final String lockName;

    private final String jdbcUrl;

    private final String username;

    private final String password;

    private final SpiOptions options;

    /**
     * @param sourceId the identity of the stream, e.g. {@code 10.0.0.9:3306}; every replica of the
     *                 same job has to use the same one
     * @param lockName the name of the resource that is competed for (the name of the MySQL lock, the
     *                 path of the znode, the key of etcd, ...)
     * @param jdbcUrl  the JDBC URL of the source MySQL
     * @param username the account of the source MySQL
     * @param password the password of the account
     * @param options  the options of the implementation
     */
    public LeaderElectorContext(
            String sourceId, String lockName, String jdbcUrl, String username, String password, SpiOptions options) {
        this.sourceId = sourceId;
        this.lockName = lockName;
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.options = options == null ? SpiOptions.of(null) : options;
    }

    /**
     * @return the identity of the stream
     */
    public String sourceId() {
        return sourceId;
    }

    /**
     * @return the name of the resource that is competed for
     */
    public String lockName() {
        return lockName;
    }

    /**
     * @return the JDBC URL of the source MySQL
     */
    public String jdbcUrl() {
        return jdbcUrl;
    }

    /**
     * @return the account of the source MySQL
     */
    public String username() {
        return username;
    }

    /**
     * @return the password of the account
     */
    public String password() {
        return password;
    }

    /**
     * @return the options of the implementation
     */
    public SpiOptions options() {
        return options;
    }
}
