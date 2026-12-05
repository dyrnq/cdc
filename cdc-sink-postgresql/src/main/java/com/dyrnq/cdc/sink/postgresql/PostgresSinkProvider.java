package com.dyrnq.cdc.sink.postgresql;

import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The provider of the landing into a PostgreSQL.
 *
 * <p>It is registered in {@code META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider}: the jar
 * is dropped into the {@code lib/} directory of the sink and the option
 * {@code cdc.sink.sink.type} is set to {@code postgresql}.
 */
public class PostgresSinkProvider implements SinkProvider {

    @Override
    public String type() {
        return "postgresql";
    }

    @Override
    public SinkWriter createWriter(SinkContext context) throws Exception {
        return new PostgresSinkWriter(context);
    }

    @Override
    public void validate(SinkContext context) {
        // The options are read without touching the destination: a missing option (the url) or a
        // wrong one is a wrong configuration, and the sink has to stop and say what is wrong
        // instead of waiting for a destination that will never come.
        PostgresSinkOptions.from(context.options());
    }
}
