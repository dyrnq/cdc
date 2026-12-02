package com.dyrnq.cdc.sink.log;

import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The built-in landing: the changes are written to the log.
 *
 * <p>It is the default of the sink ({@code cdc.sink.sink.type=log}): it proves the whole
 * pipeline without a destination, and it is the reference of the contract of the landing.
 */
public class LogSinkProvider implements SinkProvider {

    @Override
    public String type() {
        return "log";
    }

    @Override
    public SinkWriter createWriter(SinkContext context) {
        return new LogSinkWriter(context);
    }
}
