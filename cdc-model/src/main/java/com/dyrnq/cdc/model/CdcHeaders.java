package com.dyrnq.cdc.model;

/**
 * MQ message header names.
 *
 * <p>The message body only carries the change type and the values of the row
 * ({@code {"op":<byte>,"row":{...}}}). Everything that surrounds them (database/table
 * name, offset, GTID, event time, raw DDL) is carried in headers instead, so
 * downstream consumers that only read the value are unaffected.
 */
public final class CdcHeaders {

    /**
     * Database name.
     */
    public static final String DB = "cdc.db";

    /**
     * Table name.
     */
    public static final String TABLE = "cdc.table";

    /**
     * Change type; the ASCII decimal form of {@link OpType#code()} ("0"~"4").
     */
    public static final String OP = "cdc.op";

    /**
     * Binlog offset, a JSON string shaped like
     * {@code {"file":"mysql-bin.000123","position":45678,"gtid":"uuid:23","eventTs":1700000000}}.
     */
    public static final String OFFSET = "cdc.offset";

    /**
     * GTID of the current transaction; empty when GTID is not enabled.
     */
    public static final String GTID = "cdc.gtid";

    /**
     * Binlog event timestamp (epoch millis, ASCII decimal).
     */
    public static final String TS = "cdc.ts";

    /**
     * Raw DDL statement; only carried by DDL records.
     */
    public static final String DDL = "cdc.ddl";

    /**
     * The schema of the table of the change: the columns with their types and the primary key.
     *
     * <p>The body only carries the values of a row, so the types are lost on the way to the
     * sink; this header carries them, the way the schema of a Kafka Connect record does. The
     * value is a JSON string shaped like
     * {@code {"columns":[{"name":"id","type":"BIGINT","nullable":false,"primaryKey":true}],"primaryKeys":["id"]}}.
     */
    public static final String SCHEMA = "cdc.schema";

    /**
     * The content of the message is gone: the entry of the queue was trimmed before it could be
     * read.
     *
     * <p>The Redis Streams are trimmed by the producer, and their trimming does not know the
     * pending list of the consumer groups: an entry that was delivered but not acknowledged can
     * be dropped. The consumer then reads an entry whose content is not there any more, and it
     * says so with this header: the message cannot be landed, and retrying it never succeeds.
     */
    public static final String UNREADABLE = "cdc.unreadable";

    private CdcHeaders() {}
}
