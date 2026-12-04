package com.dyrnq.cdc.spi;

import java.util.Locale;

/**
 * The JDBC URLs of the capture and of the backends of the HA mode.
 *
 * <p>The driver of MySQL waits for the answer of the server <b>for ever</b> when the timeouts
 * are not set: {@code connectTimeout} and {@code socketTimeout} are 0 by default, and 0 means
 * "no timeout". A capture whose source does not answer (a fault of the network, a restart of the
 * server) waits with it then: the thread that waits is stuck, and the capture does not do what
 * it is there for - the takeover of the HA mode, the write of the offset, the schema of a table.
 *
 * <p>The timeouts are added to the URL when it does not have them: a configuration that sets
 * them is left alone (the operator knows better than the default).
 */
public final class JdbcUrls {

    /**
     * How long the connection to the server may take (milliseconds, the unit of MySQL).
     */
    public static final int DEFAULT_CONNECT_TIMEOUT_MS = 5_000;

    /**
     * How long the answer of the server may take (milliseconds, the unit of MySQL).
     */
    public static final int DEFAULT_SOCKET_TIMEOUT_MS = 10_000;

    private JdbcUrls() {}

    /**
     * Adds the timeouts to a JDBC URL when it does not have them.
     *
     * <p>The unit of the timeouts is the one of the driver of the URL: MySQL counts them in
     * milliseconds, PostgreSQL in seconds.
     *
     * @param url the URL
     * @return the URL with the timeouts
     */
    public static String withTimeouts(String url) {
        if (url == null || url.isBlank()) {
            return url;
        }
        if (isPostgreSql(url)) {
            // PostgreSQL counts the timeouts in seconds
            return withTimeouts(url, DEFAULT_CONNECT_TIMEOUT_MS / 1000, DEFAULT_SOCKET_TIMEOUT_MS / 1000);
        }
        return withTimeouts(url, DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SOCKET_TIMEOUT_MS);
    }

    /**
     * Adds the timeouts to a JDBC URL when it does not have them.
     *
     * @param url              the URL
     * @param connectTimeout   how long the connection may take
     * @param socketTimeout    how long the answer of the server may take
     * @return the URL with the timeouts
     */
    public static String withTimeouts(String url, int connectTimeout, int socketTimeout) {
        if (url == null || url.isBlank()) {
            return url;
        }
        String lower = url.toLowerCase(Locale.ROOT);
        boolean connect = lower.contains("connecttimeout=");
        boolean socket = lower.contains("sockettimeout=");
        if (connect && socket) {
            return url;
        }
        StringBuilder sb = new StringBuilder(url);
        char sep = url.indexOf('?') < 0 ? '?' : '&';
        if (!connect) {
            sb.append(sep).append("connectTimeout=").append(connectTimeout);
            sep = '&';
        }
        if (!socket) {
            sb.append(sep).append("socketTimeout=").append(socketTimeout);
        }
        return sb.toString();
    }

    /**
     * Whether the URL points at a PostgreSQL database.
     *
     * @param url the URL
     * @return whether it is a PostgreSQL URL
     */
    static boolean isPostgreSql(String url) {
        return url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:postgresql:");
    }
}
