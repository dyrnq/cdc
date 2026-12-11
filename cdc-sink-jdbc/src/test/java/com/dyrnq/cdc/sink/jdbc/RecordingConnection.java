package com.dyrnq.cdc.sink.jdbc;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * A connection that does not talk to a database and that remembers the statements that were
 * executed on it.
 *
 * <p>It is a dynamic proxy: the tests of the landing do not need a database, they only need to
 * know what the landing did.
 */
final class RecordingConnection {

    /**
     * The statements that were executed on the connection.
     */
    private final List<String> statements = new ArrayList<>();

    /**
     * Whether the connection was closed.
     */
    private boolean closed;

    /**
     * The text of the statements that fail.
     */
    private String failure;

    /**
     * The code of the error of the statements that fail.
     */
    private int failureCode;

    /**
     * The connection itself: it is the same object for the whole life of the fake one.
     */
    private final Connection proxy = (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (p, method, args) -> {
                switch (method.getName()) {
                    case "isClosed":
                        return closed;
                    case "isValid":
                        return !closed;
                    case "close":
                        closed = true;
                        return null;
                    case "getAutoCommit":
                        return Boolean.TRUE;
                    case "setAutoCommit":
                    case "commit":
                    case "rollback":
                        return null;
                    case "createStatement":
                        return statement();
                    case "prepareStatement":
                        return preparedStatement();
                    case "getMetaData":
                        return metadata();
                    case "toString":
                        return "the recording connection";
                    case "hashCode":
                        return System.identityHashCode(p);
                    case "equals":
                        return p == args[0];
                    default:
                        return null;
                }
            });

    /**
     * @return the connection
     */
    Connection connection() {
        return proxy;
    }

    /**
     * The statements that were executed on the connection.
     *
     * @return the statements
     */
    List<String> statements() {
        return statements;
    }

    /**
     * Makes the connection fail when a statement that holds the given text is executed.
     *
     * @param text the text of the statement
     * @param code the code of the error (1050 is the table that is there already)
     */
    void failOn(String text, int code) {
        this.failure = text;
        this.failureCode = code;
    }

    /**
     * A prepared statement: it answers that the schema of the destination exists, so that the
     * landing does not try to create it.
     *
     * @return the statement
     */
    private Statement preparedStatement() {
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (p, method, args) -> {
                    switch (method.getName()) {
                        case "executeQuery":
                            return resultSet();
                        case "setString":
                        case "close":
                            return null;
                        case "toString":
                            return "the recording prepared statement";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }

    /**
     * A result set that holds one row: the schema of the destination exists.
     *
     * @return the result set
     */
    private ResultSet resultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(), new Class<?>[] {ResultSet.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "next":
                            return Boolean.TRUE;
                        case "close":
                            return null;
                        case "toString":
                            return "the recording result set";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }

    /**
     * The metadata of the fake database: it holds no table at all.
     *
     * <p>The landing reads the metadata of the tables of the destination (to know whether a table
     * is there already, for instance), so the fake has to answer it.
     *
     * @return the metadata
     */
    private DatabaseMetaData metadata() {
        return (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(), new Class<?>[] {DatabaseMetaData.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "getTables":
                        case "getColumns":
                        case "getPrimaryKeys":
                        case "getIndexInfo":
                            // no table is in the destination
                            return emptyResultSet();
                        case "toString":
                            return "the recording metadata";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }

    /**
     * A result set that holds no row at all.
     *
     * @return the result set
     */
    private ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(), new Class<?>[] {ResultSet.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "next":
                            return Boolean.FALSE;
                        case "close":
                            return null;
                        case "toString":
                            return "the empty recording result set";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }

    /**
     * A statement that remembers what was executed on it.
     *
     * @return the statement
     */
    private Statement statement() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(), new Class<?>[] {Statement.class}, (p, method, args) -> {
                    switch (method.getName()) {
                        case "execute":
                            String sql = String.valueOf(args[0]);
                            statements.add(sql);
                            if (failure != null && sql.contains(failure)) {
                                throw new SQLException("Table '" + failure + "' already exists", "S1000", failureCode);
                            }
                            return Boolean.TRUE;
                        case "close":
                            return null;
                        case "toString":
                            return "the recording statement";
                        case "hashCode":
                            return System.identityHashCode(p);
                        case "equals":
                            return p == args[0];
                        default:
                            return null;
                    }
                });
    }
}
