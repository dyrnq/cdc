package com.dyrnq.cdc.model;

import java.util.Map;

/**
 * The MQ message body - the change type and the values of the row.
 *
 * <p>The serialized form looks like:
 * <pre>{@code {"op":2,"row":{"id":1,"order_no":"A001","f_ts":1700000000000}}}</pre>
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
     * the last key is always {@code f_ts} (materialization time, epoch millis).
     */
    private Map<String, Object> row;

    public MessageBody() {}

    public MessageBody(byte op, Map<String, Object> row) {
        this.op = op;
        this.row = row;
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
}
