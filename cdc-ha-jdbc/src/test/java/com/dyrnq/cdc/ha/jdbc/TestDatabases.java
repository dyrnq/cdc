package com.dyrnq.cdc.ha.jdbc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * The databases the tests of the JDBC backend run against.
 *
 * <p>They need a real database; the ones that are not available are skipped.
 */
public final class TestDatabases {

    /**
     * A database of the tests: the credentials, the URL and where the offset table lives.
     *
     * @param name     the name of the database
     * @param url      the JDBC URL
     * @param username the account
     * @param password the password of the account
     * @param schema   the schema of the offset table
     * @param table    the name of the offset table
     */
    public record Database(String name, String url, String username, String password, String schema, String table) {}

    private TestDatabases() {}

    /**
     * @return the databases the tests run against: the MySQL and the PostgreSQL of the local machine
     */
    public static List<Database> all() {
        return List.of(
                new Database(
                        "mysql",
                        "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                                + "&characterEncoding=UTF-8",
                        "root",
                        "root",
                        "cdc_offset_test",
                        "cdc_offset_test"),
                new Database(
                        "postgres",
                        "jdbc:postgresql://127.0.0.1:5432/postgres",
                        "postgres",
                        "postgres",
                        "cdc_offset_test",
                        "cdc_offset_test"));
    }

    /**
     * Opens a connection to a database.
     *
     * @param database the database
     * @return the connection
     * @throws SQLException when the database cannot be reached
     */
    public static Connection connect(Database database) throws SQLException {
        return DriverManager.getConnection(database.url(), database.username(), database.password());
    }

    /**
     * Removes the offset table (and its schema) of a database, so that the test starts from
     * scratch.
     *
     * @param database the database
     */
    public static void drop(Database database) {
        String[] statements;
        if ("mysql".equals(database.name())) {
            statements = new String[] {
                "DROP TABLE IF EXISTS `" + database.schema() + "`.`" + database.table() + "`",
                "DROP DATABASE IF EXISTS `" + database.schema() + "`"
            };
        } else {
            statements = new String[] {
                "DROP TABLE IF EXISTS \"" + database.schema() + "\".\"" + database.table() + "\"",
                "DROP SCHEMA IF EXISTS \"" + database.schema() + "\" CASCADE"
            };
        }
        try (Connection c = connect(database);
                Statement st = c.createStatement()) {
            for (String statement : statements) {
                try {
                    st.execute(statement);
                } catch (SQLException e) {
                    // MySQL refuses to drop the table of a database that does not exist: the
                    // statement that follows drops it anyway.
                }
            }
        } catch (SQLException e) {
            // the test environment is not clean, the test itself reports the problem
        }
    }
}
