package com.dyrnq.cdc.sink.jdbc;

/**
 * The DDL of the source cannot be written to the destination.
 *
 * <p>A destination that does not speak the dialect of the source (a PostgreSQL against a MySQL
 * source) cannot run the statement of the source as it is: the backticks are not the quotes of
 * PostgreSQL, {@code INT(11)} is not a type of PostgreSQL and {@code ENGINE=InnoDB} is not
 * understood at all.
 *
 * <p>The statement is not refused silently: it is applied as it is, and the destination refuses
 * it with an error that says nothing about the real cause (a syntax error), which the sink
 * cannot tell from a transient one. The landing says so instead, and the failure is
 * <b>permanent</b>: no attempt will translate the statement.
 */
public class UntranslatableDdlException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message why the statement cannot be written to the destination
     */
    public UntranslatableDdlException(String message) {
        super(message);
    }
}
