package com.dyrnq.cdc.mysql;

/**
 * A row of the stream cannot be decoded.
 *
 * <p>The rows are decoded against the schema of their table, so a row that cannot be decoded
 * (the TABLE_MAP of its table is missing, or the schema of the position cannot be rebuilt) must
 * <b>not</b> be consumed: the offset would move past it and it would never be read again. The
 * data would be lost without a trace.
 *
 * <p>The capture cuts the connection and reads the transaction again (the same path as
 * {@link SchemaUnavailableException}), so the rows are published as soon as they can be decoded.
 * The operator has to repair the source in the meantime (the source has to send the column names
 * of the position: {@code binlog_row_metadata=FULL}).
 */
public class UndecodableRowException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * The table whose rows cannot be decoded.
     */
    private final String table;

    /**
     * Why the rows cannot be decoded.
     */
    private final String reason;

    /**
     * Creates the exception.
     *
     * @param table  the table whose rows cannot be decoded
     * @param reason why they cannot be decoded
     */
    public UndecodableRowException(String table, String reason) {
        super("the rows of " + table + " cannot be decoded: " + reason);
        this.table = table;
        this.reason = reason;
    }

    /**
     * @return the table whose rows cannot be decoded
     */
    public String table() {
        return table;
    }

    /**
     * @return why the rows cannot be decoded
     */
    public String reason() {
        return reason;
    }
}
