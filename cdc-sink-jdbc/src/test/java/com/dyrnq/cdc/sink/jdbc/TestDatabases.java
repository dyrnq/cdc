package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;

/**
 * The databases the tests of the landing run against.
 *
 * <p>They need a real database; the ones that are not available are skipped.
 */
public final class TestDatabases {

    /**
     * A database of the tests: its name, the JDBC URL and the credentials.
     *
     * @param name     the name of the database
     * @param url      the JDBC URL
     * @param username the account
     * @param password the password of the account
     */
    public record Database(String name, String url, String username, String password) {}

    private TestDatabases() {}

    /**
     * @return the databases the tests run against: the MySQL and the PostgreSQL of the local
     *         machine
     */
    public static List<Database> all() {
        return List.of(
                new Database(
                        "mysql",
                        "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                                + "&characterEncoding=UTF-8",
                        "root",
                        "root"),
                new Database("postgres", "jdbc:postgresql://127.0.0.1:5432/postgres", "postgres", "postgres"));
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
     * Removes the schema (or the database) of the tests, so that the test starts from scratch.
     *
     * @param database the database
     * @param schema   the name of the schema
     */
    public static void drop(Database database, String schema) {
        String sql = "mysql".equals(database.name())
                ? "DROP DATABASE IF EXISTS `" + schema + "`"
                : "DROP SCHEMA IF EXISTS \"" + schema + "\" CASCADE";
        try (Connection c = connect(database);
                java.sql.Statement statement = c.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            // the schema does not exist: nothing to remove
        }
    }

    /**
     * Counts the rows of a table.
     *
     * @param database the database
     * @param schema   the schema of the table
     * @param table    the name of the table
     * @return the number of the rows
     * @throws SQLException when the table cannot be read
     */
    public static int count(Database database, String schema, String table) throws SQLException {
        String name = "mysql".equals(database.name())
                ? "`" + schema + "`.`" + table + "`"
                : "\"" + schema + "\".\"" + table + "\"";
        try (Connection c = connect(database);
                java.sql.Statement statement = c.createStatement();
                java.sql.ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + name)) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
