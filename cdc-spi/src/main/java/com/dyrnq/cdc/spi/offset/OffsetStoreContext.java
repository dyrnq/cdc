package com.dyrnq.cdc.spi.offset;

import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The context an offset storage is created in.
 *
 * <p>It carries everything an implementation may need that is not implementation specific: the
 * identity of the stream, the connection to the source MySQL and the options of the implementation.
 */
public final class OffsetStoreContext {

    private final String sourceId;

    private final String jdbcUrl;

    private final String username;

    private final String password;

    private final SpiOptions options;

    /**
     * @param sourceId the identity of the stream, e.g. {@code 10.0.0.9:3306}; every replica of the
     *                 same job has to use the same one
     * @param jdbcUrl  the JDBC URL of the source MySQL
     * @param username the account of the source MySQL
     * @param password the password of the account
     * @param options  the options of the implementation
     */
    public OffsetStoreContext(String sourceId, String jdbcUrl, String username, String password, SpiOptions options) {
        this.sourceId = sourceId;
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
