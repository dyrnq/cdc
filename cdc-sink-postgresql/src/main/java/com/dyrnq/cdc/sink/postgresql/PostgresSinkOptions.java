package com.dyrnq.cdc.sink.postgresql;

import com.dyrnq.cdc.sink.jdbc.JdbcSinkOptions;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * The options of the PostgreSQL landing.
 *
 * <p>They are the options of the generic JDBC landing (see {@link JdbcSinkOptions}) plus the ones
 * of the specialization:
 *
 * <table border="1">
 *   <caption>The options of the specialization</caption>
 *   <tr><th>Option</th><th>Default</th><th>Meaning</th></tr>
 *   <tr><td>{@code copy}</td><td>true</td><td>whether the rows are read with {@code COPY}
 *       (the fast path) or with an ordinary {@code INSERT}</td></tr>
 *   <tr><td>{@code copy-threshold}</td><td>2</td><td>the number of rows from which the fast path
 *       is used (below it, an ordinary {@code INSERT} is faster than a temporary table)</td></tr>
 * </table>
 */
public final class PostgresSinkOptions {

    private final JdbcSinkOptions jdbc;

    private final boolean copy;

    private final int copyThreshold;

    private PostgresSinkOptions(JdbcSinkOptions jdbc, boolean copy, int copyThreshold) {
        this.jdbc = jdbc;
        this.copy = copy;
        this.copyThreshold = copyThreshold;
    }

    /**
     * Reads the options of the landing.
     *
     * @param options the options of the namespace {@code cdc.sink.sink.options}
     * @return the options
     * @throws IllegalArgumentException when a required option is missing or an option is wrong
     */
    public static PostgresSinkOptions from(SpiOptions options) {
        return new PostgresSinkOptions(
                JdbcSinkOptions.from(options),
                options.getBoolean("copy", true),
                Math.max(1, options.getInt("copy-threshold", 2)));
    }

    /**
     * @return the options of the generic JDBC landing
     */
    public JdbcSinkOptions jdbc() {
        return jdbc;
    }

    /**
     * @return whether the rows are read with {@code COPY}
     */
    public boolean copy() {
        return copy;
    }

    /**
     * @return the number of rows from which the fast path is used
     */
    public int copyThreshold() {
        return copyThreshold;
    }

    /**
     * @return the options as a text, for the log
     */
    public String describe() {
        return jdbc.describe() + " copy=" + copy + " copyThreshold=" + copyThreshold;
    }
}
