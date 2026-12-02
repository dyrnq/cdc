package com.dyrnq.cdc.sink.es;

import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkProvider;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The provider of the Elasticsearch landing.
 *
 * <p>It is the entry point of the extension: it is registered in
 * {@code META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider} and it is found by the type
 * {@code es} of the configuration ({@code cdc.sink.sink.type}).
 */
public class EsSinkProvider implements SinkProvider {

    @Override
    public String type() {
        return "es";
    }

    @Override
    public SinkWriter createWriter(SinkContext context) throws Exception {
        return new EsSinkWriter(context);
    }
}
