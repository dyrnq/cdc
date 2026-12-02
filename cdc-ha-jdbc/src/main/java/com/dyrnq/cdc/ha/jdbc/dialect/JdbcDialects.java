package com.dyrnq.cdc.ha.jdbc.dialect;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * The registry of the dialects: it finds out which database a connection talks to.
 *
 * <p>The dialect is <b>detected</b>, not configured: the deployment names a JDBC URL, the database
 * behind it decides how the offset table and the lock are handled. The detection uses the
 * {@link DatabaseMetaData#getDatabaseProductName()} of the connection, because it is the database
 * that answers, not the URL that guesses. The prefix of the URL is only the fallback, for the case
 * where the metadata cannot be read.
 */
public final class JdbcDialects {

    private static final List<JdbcDialect> DIALECTS =
            Collections.unmodifiableList(new ArrayList<>(List.of(new MysqlDialect(), new PostgresDialect())));

    private JdbcDialects() {}

    /**
     * @return the dialects that are known
     */
    public static List<JdbcDialect> dialects() {
        return DIALECTS;
    }

    /**
     * Detects the dialect of a connection.
     *
     * @param connection the connection to the database
     * @param jdbcUrl    the URL of the connection, used when the metadata cannot be read
     * @return the dialect
     * @throws SQLException when the connection cannot be reached
     * @throws IllegalStateException when the database is not supported
     */
    public static JdbcDialect detect(Connection connection, String jdbcUrl) throws SQLException {
        String product = productName(connection);
        JdbcDialect dialect = byProductName(product);
        if (dialect == null) {
            dialect = byUrl(jdbcUrl);
        }
        if (dialect == null) {
            throw new IllegalStateException("Unsupported database: '" + product + "' (" + jdbcUrl + ")."
                    + " The supported ones are: " + names() + ". Add a dialect of your own to support another one.");
        }
        return dialect;
    }

    /**
     * Looks a dialect up by the name of the product of the driver.
     *
     * @param productName the product name, e.g. {@code MySQL}
     * @return the dialect, or {@code null} when the database is not supported
     */
    public static JdbcDialect byProductName(String productName) {
        if (productName == null || productName.isBlank()) {
            return null;
        }
        String name = productName.trim().toLowerCase(Locale.ROOT);
        for (JdbcDialect dialect : DIALECTS) {
            if (name.startsWith(dialect.name())) {
                return dialect;
            }
        }
        // MariaDB speaks the dialect of MySQL
        if (name.startsWith("mariadb")) {
            return byProductName("mysql");
        }
        return null;
    }

    /**
     * Looks a dialect up by the prefix of the JDBC URL.
     *
     * @param jdbcUrl the URL, e.g. {@code jdbc:postgresql://10.0.0.9:5432/cdc}
     * @return the dialect, or {@code null} when the URL is not known
     */
    public static JdbcDialect byUrl(String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return null;
        }
        String url = jdbcUrl.trim().toLowerCase(Locale.ROOT);
        if (url.startsWith("jdbc:mysql:") || url.startsWith("jdbc:mariadb:")) {
            return byProductName("mysql");
        }
        if (url.startsWith("jdbc:postgresql:")) {
            return byProductName("postgres");
        }
        return null;
    }

    /**
     * The 64 bit key of an advisory lock: the name of the lock is hashed into it.
     *
     * <p>The hash is FNV-1a, so it is stable across the JVMs and the versions — every replica has
     * to compute the same key out of the same name.
     *
     * @param lockName the name of the lock
     * @return the key
     */
    public static long lockKey(String lockName) {
        final long offsetBasis = 0xcbf29ce484222325L;
        final long prime = 0x100000001b3L;
        long hash = offsetBasis;
        if (lockName != null) {
            for (byte b : lockName.getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
                hash ^= (b & 0xFF);
                hash *= prime;
            }
        }
        return hash;
    }

    private static String productName(Connection connection) {
        if (connection == null) {
            return null;
        }
        try {
            DatabaseMetaData meta = connection.getMetaData();
            if (meta == null) {
                return null;
            }
            return meta.getDatabaseProductName();
        } catch (SQLException e) {
            // The metadata is the preferred source, but a driver that does not answer is not a
            // reason to give up: the prefix of the URL is the fallback.
            return null;
        }
    }

    private static List<String> names() {
        List<String> names = new ArrayList<>();
        for (JdbcDialect dialect : DIALECTS) {
            names.add(dialect.name());
        }
        return names;
    }
}
