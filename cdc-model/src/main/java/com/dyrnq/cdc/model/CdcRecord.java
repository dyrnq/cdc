package com.dyrnq.cdc.model;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A change record produced by the capture kernel - the envelope passed around
 * inside the capture process.
 *
 * <p>It carries everything needed for both the body ({@code op} + {@code row})
 * and the headers ({@code db}/{@code table}/{@code op}/{@code offset}/{@code gtid}/
 * {@code ts}/{@code ddl}); cdc-capture splits it into the MQ message value and headers.
 */
public class CdcRecord {

    /**
     * Database name.
     */
    private String db;

    /**
     * Table name.
     */
    private String table;

    /**
     * Change type.
     */
    private OpType op;

    /**
     * Row data. Key order matches the table column order, {@code __cdc_f_ts} comes last.
     */
    private Map<String, Object> row = new LinkedHashMap<>();

    /**
     * Message key (the encoded values of the primary key, the identity of the row); may be
     * {@code null}.
     */
    private String key;

    /**
     * The image of the row before the change; {@code null} when the change has none.
     *
     * <p>Only an UPDATE carries it: it tells the sink which row the change replaces, so that a
     * row whose identity changed (its primary key changed) is removed instead of being
     * duplicated in the destination.
     *
     * <p>It holds the columns that are in the image of the binlog: <b>a column that is not in
     * the map is not a column whose value is NULL</b>, it is a column whose value is unknown
     * (the source sent a partial image, {@code binlog_row_image=MINIMAL}).
     */
    private Map<String, Object> before;

    /**
     * The key of the image before the change; {@code null} when it is not known.
     *
     * <p>It is the key of the message, computed the same way, but out of the image before the
     * change. It is {@code null} when the capture does not build keys, and when the image before
     * the change does not carry the columns the key is made of.
     */
    private String beforeKey;

    /**
     * Binlog offset.
     */
    private BinlogOffset offset;

    /**
     * GTID of the current transaction; empty when GTID is not enabled.
     */
    private String gtid = "";

    /**
     * Binlog event timestamp (epoch millis).
     */
    private long ts;

    /**
     * Raw DDL statement; only carried by {@link OpType#DDL} records.
     */
    private String ddl;

    /**
     * The schema of the table of the change; {@code null} when it is not known.
     *
     * <p>It is published in the header {@code cdc.schema}: the body only carries the values of
     * the row, so without it a sink cannot tell a date from a text and cannot address a row by
     * the names of its primary key columns.
     */
    private TableSchemaInfo schema;

    public CdcRecord() {}

    public CdcRecord(String db, String table, OpType op) {
        this.db = db;
        this.table = table;
        this.op = op;
    }

    /**
     * @return database name
     */
    public String getDb() {
        return db;
    }

    /**
     * @param db database name
     */
    public void setDb(String db) {
        this.db = db;
    }

    /**
     * @return table name
     */
    public String getTable() {
        return table;
    }

    /**
     * @param table table name
     */
    public void setTable(String table) {
        this.table = table;
    }

    /**
     * @return change type
     */
    public OpType getOp() {
        return op;
    }

    /**
     * @param op change type
     */
    public void setOp(OpType op) {
        this.op = op;
    }

    /**
     * @return row data
     */
    public Map<String, Object> getRow() {
        return row;
    }

    /**
     * @param row row data
     */
    public void setRow(Map<String, Object> row) {
        this.row = row;
    }

    /**
     * @return message key
     */
    public String getKey() {
        return key;
    }

    /**
     * @param key message key
     */
    public void setKey(String key) {
        this.key = key;
    }

    /**
     * @return the image of the row before the change, {@code null} when the change has none
     */
    public Map<String, Object> getBefore() {
        return before;
    }

    /**
     * @param before the image of the row before the change
     */
    public void setBefore(Map<String, Object> before) {
        this.before = before;
    }

    /**
     * @return the key of the image before the change, {@code null} when it is not known
     */
    public String getBeforeKey() {
        return beforeKey;
    }

    /**
     * @param beforeKey the key of the image before the change
     */
    public void setBeforeKey(String beforeKey) {
        this.beforeKey = beforeKey;
    }

    /**
     * @return binlog offset
     */
    public BinlogOffset getOffset() {
        return offset;
    }

    /**
     * @param offset binlog offset
     */
    public void setOffset(BinlogOffset offset) {
        this.offset = offset;
    }

    /**
     * @return GTID of the current transaction
     */
    public String getGtid() {
        return gtid;
    }

    /**
     * @param gtid GTID of the current transaction
     */
    public void setGtid(String gtid) {
        this.gtid = gtid;
    }

    /**
     * @return binlog event timestamp (epoch millis)
     */
    public long getTs() {
        return ts;
    }

    /**
     * @param ts binlog event timestamp (epoch millis)
     */
    public void setTs(long ts) {
        this.ts = ts;
    }

    /**
     * @return raw DDL statement
     */
    public String getDdl() {
        return ddl;
    }

    /**
     * @param ddl raw DDL statement
     */
    public void setDdl(String ddl) {
        this.ddl = ddl;
    }

    /**
     * @return the schema of the table of the change, {@code null} when it is not known
     */
    public TableSchemaInfo getSchema() {
        return schema;
    }

    /**
     * @param schema the schema of the table of the change
     */
    public void setSchema(TableSchemaInfo schema) {
        this.schema = schema;
    }

    /**
     * @return whether this is a DDL record
     */
    public boolean isDdl() {
        return op == OpType.DDL;
    }
}
