package com.dyrnq.cdc.ha.jdbc;

/**
 * The loading of the JDBC drivers.
 *
 * <p>A driver that registers itself with the {@link java.sql.DriverManager} (every driver of the
 * JDBC 4 and later does) is found without being named. The drivers of the databases that are not
 * the source of the capture have to be on the classpath though: the PostgreSQL driver is bundled
 * with {@code cdc-ha-jdbc}, another one is added to the {@code lib/} directory of the capture.
 *
 * <p>When the driver of the database is not registered, the name of its class can be given with the
 * {@code driver} option, and it is loaded here — with a message that says what is missing, instead
 * of the "No suitable driver" of the {@link java.sql.DriverManager}.
 */
public final class JdbcDrivers {

    private JdbcDrivers() {}

    /**
     * Loads a JDBC driver by its class name.
     *
     * @param className the name of the driver, e.g. {@code org.postgresql.Driver}; {@code null} and
     *                  an empty name are ignored
     * @throws IllegalStateException when the driver is not on the classpath
     */
    public static void load(String className) {
        if (className == null || className.isBlank()) {
            return;
        }
        try {
            Class.forName(className.trim());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "The JDBC driver " + className + " is not on the classpath."
                            + " Put its jar into the lib/ directory of the capture, or remove the option that names it.",
                    e);
        }
    }
}
