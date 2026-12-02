package com.dyrnq.cdc.sink.log;

import java.util.List;
import java.util.logging.Logger;
import com.dyrnq.cdc.mq.JsonCodec;
import com.dyrnq.cdc.spi.sink.SinkContext;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * The built-in landing: it only writes the changes to the log.
 *
 * <p>The format of a line is the one the end-to-end test parses:
 *
 * <pre>{@code [SINK] topic=flink.demo.t_order op=insert db=demo table=t_order key=42 ts=1700000000000 row={"id":42,"order_no":"A001"}}</pre>
 *
 * <p>The row is only written when the option {@code log-payload} is on (it is on by default).
 */
public class LogSinkWriter implements SinkWriter {

    private static final Logger LOG = Logger.getLogger(LogSinkWriter.class.getName());

    /**
     * Whether the row of a change is written to the log.
     */
    private final boolean logPayload;

    private final JsonCodec codec = new JsonCodec();

    public LogSinkWriter(SinkContext context) {
        this.logPayload = context.options().getBoolean("log-payload", true);
    }

    @Override
    public void write(List<SinkRecord> records) {
        for (SinkRecord record : records) {
            StringBuilder sb = new StringBuilder(200);
            sb.append("[SINK] ").append(record.summary());
            if (logPayload) {
                sb.append(" row=").append(codec.encodeRow(record.row()));
            }
            LOG.info(sb.toString());
        }
    }
}
