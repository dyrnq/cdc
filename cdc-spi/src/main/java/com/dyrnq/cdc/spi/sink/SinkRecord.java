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
 *     <li>{@code key} — the key of the message, i.e. the encoded values of the primary key (the
 *         identity of the row); it is {@code null} when the source has no primary key;</li>
 *     <li>{@code op} — the type of the change (insert / update / delete / DDL);</li>
 *     <li>{@code database} / {@code table} — the names of the source database and table;</li>
 *     <li>{@code ddl} — the raw statement of a DDL, empty for the other changes;</li>
 *     <li>{@code ts} — the timestamp of the binlog event (epoch millis);</li>
 *     <li>{@code row} — the row of the change (the columns and their values);</li>
 *     <li>{@code schema} — the schema of the table of the change, {@code null} when the message
 *         carries no {@code cdc.schema} header (a capture of an older version);</li>
 *     <li>{@code before} — the image of the row before the change, empty when the change has
 *         none;</li>
 *     <li>{@code beforeKey} — the key of the image before the change, {@code null} when it is
 *         not known.</li>
 * </ul>
 *
 * <p><b>The database and the table come from the headers</b> ({@code cdc.db} /
 * {@code cdc.table}), not from the topic: the topic is in the CDC topic space, and an
 * implementation that maps the topics to something else (a physical table, a schema, an index)
 * needs the real names.
 *
 * <p>The row of a delete carries the image <b>before</b> the delete, the row of an update the
 * image <b>after</b> the update. The image <b>before</b> an update is carried by {@code before}:
 * it tells which row the update replaces, so that a row whose identity changed (its primary key
 * changed) is removed instead of being duplicated in the destination.
 *
 * <p><b>A column that is not in {@code before} is not a column whose value is NULL</b>, it is a
 * column whose value is not known (the capture sent a partial image). The same holds for
 * {@code beforeKey}: it is {@code null} when the identity of the row before the change could not
 * be computed.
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
        TableSchemaInfo schema,
        Map<String, Object> before,
        String beforeKey) {

    public SinkRecord {
        topic = topic == null ? "" : topic;
        database = database == null ? "" : database;
        table = table == null ? "" : table;
        ddl = ddl == null ? "" : ddl;
        row = row == null ? Map.of() : Collections.unmodifiableMap(row);
        before = before == null ? Map.of() : Collections.unmodifiableMap(before);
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
     * Creates a change without an image before it (a message of a capture that does not publish
     * it).
     *
     * @param topic    the topic the change was published to
     * @param key      the key of the message
     * @param op       the type of the change
     * @param database the source database
     * @param table    the source table
     * @param ddl      the raw statement of a DDL
     * @param ts       the timestamp of the binlog event
     * @param row      the row of the change
     * @param schema   the schema of the table of the change
     */
    public SinkRecord(
            String topic,
            String key,
            OpType op,
            String database,
            String table,
            String ddl,
            long ts,
            Map<String, Object> row,
            TableSchemaInfo schema) {
        this(topic, key, op, database, table, ddl, ts, row, schema, null, null);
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
     * <p>A change that carries an image before it also carries the key of that image, so that
     * the log tells which row the change replaces:
     *
     * <pre>{@code topic=flink.demo.t_order op=update_after db=demo table=t_order key=43 ts=1700000000000 before_key=42}</pre>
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
        if (beforeKey != null && !beforeKey.isEmpty()) {
            sb.append(" before_key=").append(beforeKey);
        }
        if (!ddl.isEmpty()) {
            sb.append(" ddl=").append(ddl);
        }
        return sb.toString();
    }
}
