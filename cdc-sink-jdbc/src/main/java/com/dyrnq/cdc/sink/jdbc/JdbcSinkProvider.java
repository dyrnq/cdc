package com.dyrnq.cdc.sink.jdbc;

import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The provider of the JDBC landing.
 *
 * <p>It is registered in {@code META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider}, so the
 * jar of this module is enough to make the type {@code jdbc} available:
 *
 * <pre>{@code
 * cdc:
 *   sink:
 *     sink:
 *       type: jdbc
 *       options:
 *         url: jdbc:mysql://10.0.0.9:3306/cdc
 *         username: cdc
 *         password: secret
 * }</pre>
 *
 * <p>The dialect of the destination is detected from the database itself, so the same
 * configuration works with MySQL, PostgreSQL and the other databases that have a JDBC driver.
 */
public class JdbcSinkProvider implements SinkProvider {

    /**
     * The type of the landing, as it is written in the configuration.
     */
    public static final String TYPE = "jdbc";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public SinkWriter createWriter(SinkContext context) throws Exception {
        return new JdbcSinkWriter(context);
    }

    @Override
    public void validate(SinkContext context) {
        // The options are read without touching the destination: a missing option (the url) or a
        // wrong one is a wrong configuration, and the sink has to stop and say what is wrong
        // instead of waiting for a destination that will never come.
        JdbcSinkOptions.from(context.options());
    }
}
