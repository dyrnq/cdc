package com.dyrnq.cdc.ha.zookeeper.offset;

/**
 * The payload of the offset znode.
 *
 * <p>It is a JSON object, e.g.
 * {@code {"epoch":3,"file":"mysql-bin.000004","position":25969,"gtid":"","eventTs":1700000000000}}.
 *
 * <p>The epoch is part of the payload on purpose: it is the fencing token of the current leadership
 * term. A write is only accepted when the epoch of the payload is still the current one, which is
 * the ZooKeeper counterpart of the {@code WHERE epoch = ?} of the MySQL storage.
 */
public final class ZkOffset {

    /**
     * The fencing token of the term that wrote this offset.
     */
    public long epoch;

    /**
     * The name of the binlog file, e.g. {@code mysql-bin.000004}.
     */
    public String file = "";

    /**
     * The position in the binlog file.
     */
    public long position;

    /**
     * The GTID set (empty when the server has no GTID).
     */
    public String gtid = "";

    /**
     * The timestamp of the last event.
     */
    public long eventTs;

    /**
     * The default constructor, needed by Jackson.
     */
    public ZkOffset() {}

    /**
     * @param epoch    the fencing token of the term
     * @param file     the name of the binlog file
     * @param position the position in the binlog file
     * @param gtid     the GTID set
     * @param eventTs  the timestamp of the last event
     */
    public ZkOffset(long epoch, String file, long position, String gtid, long eventTs) {
        this.epoch = epoch;
        this.file = file;
        this.position = position;
        this.gtid = gtid;
        this.eventTs = eventTs;
    }

    /**
     * Whether the payload holds an offset.
     *
     * <p>The payload of a term that has not written an offset yet is empty: it holds no file, no
     * position, no GTID and no timestamp. That is not a broken offset, it is the first start of a
     * capture.
     *
     * @return whether the payload is the empty one of a term that has not saved anything yet
     */
    public boolean isEmpty() {
        return (file == null || file.isBlank()) && position == 0 && (gtid == null || gtid.isBlank()) && eventTs <= 0;
    }
}
