package com.dyrnq.cdc.mysql;

import java.sql.SQLException;

/**
 * The schema of a table cannot be read: the source does not answer.
 *
 * <p>The rows of a position are decoded against the schema of their table, so they cannot be
 * decoded when the schema is unknown. The capture must not consume them in that case: the
 * connection is cut and the rows are read again when the source answers.
 *
 * <p>Dropping them instead would lose the data: the offset moves past the rows that were not
 * published, and they are never read again.
 */
public class SchemaUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * The table whose schema could not be read.
     */
    private final String table;

    /**
     * Creates the exception.
     *
     * @param table the table whose schema could not be read
     * @param cause the failure of the metadata query
     */
    public SchemaUnavailableException(String table, SQLException cause) {
        super("the schema of " + table + " cannot be read: " + cause.getMessage(), cause);
        this.table = table;
    }

    /**
     * @return the table whose schema could not be read
     */
    public String table() {
        return table;
    }
}
