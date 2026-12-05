package com.dyrnq.cdc.model;

import java.util.Map;

/**
 * The MQ message body - the change type and the values of the row.
 *
 * <p>The serialized form looks like:
 * <pre>{@code {"op":2,"row":{"id":1,"order_no":"A001","__cdc_f_ts":1700000000000}}}</pre>
 *
 * <p>An update carries the image of the row before the change as well:
 * <pre>{@code {"op":2,"row":{...},"before":{"id":1},"before_key":"1"}}</pre>
 *
 * <p>Note: the actual JSON encoding is done by {@code cdc-mq}'s JsonCodec (Jackson tree model)
 * so that key order and the {@code BigDecimal} output format can be controlled precisely;
 * this class is only a data carrier and deliberately carries no Jackson annotations,
 * which keeps cdc-model free of runtime dependencies.
 */
public class MessageBody {

    /**
     * Change type, see {@link OpType#code()}.
     */
    private byte op;

    /**
     * Row data. Keys are column names, values are JSON-serializable objects;
     * the last key is always {@code __cdc_f_ts} (materialization time, epoch millis).
     */
    private Map<String, Object> row;

    /**
     * The image of the row before the change; {@code null} when the change has none.
     *
     * <p>It holds the columns that are in the image of the binlog: a column that is not in the
     * map is a column whose value is unknown, not a column whose value is NULL.
     */
    private Map<String, Object> before;

    /**
     * The key of the image before the change; {@code null} when it is not known.
     */
    private String beforeKey;

    public MessageBody() {}

    public MessageBody(byte op, Map<String, Object> row) {
        this.op = op;
        this.row = row;
    }

    public MessageBody(byte op, Map<String, Object> row, Map<String, Object> before, String beforeKey) {
        this.op = op;
        this.row = row;
        this.before = before;
        this.beforeKey = beforeKey;
    }

    /**
     * @return change type
     */
    public byte getOp() {
        return op;
    }

    /**
     * @param op change type
     */
    public void setOp(byte op) {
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
}
