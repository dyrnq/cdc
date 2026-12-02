package com.dyrnq.cdc.spi.sink;

import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.TableSchemaInfo;

/**
 * One change to land in the destination.
 *
 * <p>It is the decoded form of a message of the CDC topic space:
 *
 * <ul>
 *     <li>{@code topic} — the topic the change was published to ({@code flink.<db>.<table>});</li>
 *     <li>{@code key} — the key of the message, i.e. the values of the primary key joined with
 *         {@code |}; it is {@code null} when the source has no primary key;</li>
 *     <li>{@code op} — the type of the change (insert / update / delete / DDL);</li>
 *     <li>{@code database} / {@code table} — the names of the source database and table;</li>
 *     <li>{@code ddl} — the raw statement of a DDL, empty for the other changes;</li>
 *     <li>{@code ts} — the timestamp of the binlog event (epoch millis);</li>
 *     <li>{@code row} — the row of the change (the columns and their values);</li>
 *     <li>{@code schema} — the schema of the table of the change, {@code null} when the message
 *         carries no {@code cdc.schema} header (a capture of an older version).</li>
 * </ul>
 *
 * <p><b>The database and the table come from the headers</b> ({@code cdc.db} /
 * {@code cdc.table}), not from the topic: the topic is in the CDC topic space, and an
 * implementation that maps the topics to something else (a physical table, a schema, an index)
 * needs the real names.
 *
 * <p>The row of a delete carries the image <b>before</b> the delete, the row of an update the
 * image <b>after</b> the update (the image before it is never published).
 */
public record SinkRecord(
        String topic,
        String key,
        OpType op,
        String database,
        String table,
        String ddl,
        long ts,
        Map<String, Object> row,
        TableSchemaInfo schema) {

    public SinkRecord {
        topic = topic == null ? "" : topic;
        database = database == null ? "" : database;
        table = table == null ? "" : table;
        ddl = ddl == null ? "" : ddl;
        row = row == null ? Map.of() : Collections.unmodifiableMap(row);
    }

    /**
     * Creates a change without a schema (a message of a capture that does not publish the
     * {@code cdc.schema} header).
     *
     * @param topic    the topic the change was published to
     * @param key      the key of the message
     * @param op       the type of the change
     * @param database the source database
     * @param table    the source table
     * @param ddl      the raw statement of a DDL
     * @param ts       the timestamp of the binlog event
     * @param row      the row of the change
     */
    public SinkRecord(
            String topic,
            String key,
            OpType op,
            String database,
            String table,
            String ddl,
            long ts,
            Map<String, Object> row) {
        this(topic, key, op, database, table, ddl, ts, row, null);
    }

    /**
     * @return whether the change is a DDL statement
     */
    public boolean isDdl() {
        return op == OpType.DDL;
    }

    /**
     * Renders the change as a single line of text, without the payload of the row.
     *
     * <p>The format is the one of the log of the sink:
     *
     * <pre>{@code topic=flink.demo.t_order op=insert db=demo table=t_order key=42 ts=1700000000000}</pre>
     *
     * @return the summary of the change
     */
    public String summary() {
        StringBuilder sb = new StringBuilder(160);
        sb.append("topic=")
                .append(topic)
                .append(" op=")
                .append(op == null ? "?" : op.name().toLowerCase(Locale.ROOT))
                .append(" db=")
                .append(database)
                .append(" table=")
                .append(table)
                .append(" key=")
                .append(key)
                .append(" ts=")
                .append(ts);
        if (!ddl.isEmpty()) {
            sb.append(" ddl=").append(ddl);
        }
        return sb.toString();
    }
}
