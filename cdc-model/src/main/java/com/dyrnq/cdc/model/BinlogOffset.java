package com.dyrnq.cdc.model;

/**
 * A binlog offset.
 *
 * <p>File/position is the primary mode for now (the target database runs with
 * {@code gtid_mode=OFF}); GTID is an optional alternative.
 */
public class BinlogOffset {

    /**
     * Binlog file name, e.g. {@code mysql-bin.000123}.
     */
    private String file;

    /**
     * Binlog position (the start position of the event).
     */
    private long position;

    /**
     * GTID set; {@code null} or empty when GTID is not enabled.
     */
    private String gtid;

    /**
     * Event timestamp (epoch millis).
     */
    private long eventTs;

    public BinlogOffset() {}

    public BinlogOffset(String file, long position) {
        this.file = file;
        this.position = position;
    }

    public BinlogOffset(String file, long position, String gtid, long eventTs) {
        this.file = file;
        this.position = position;
        this.gtid = gtid;
        this.eventTs = eventTs;
    }

    /**
     * @return binlog file name
     */
    public String getFile() {
        return file;
    }

    /**
     * @param file binlog file name
     */
    public void setFile(String file) {
        this.file = file;
    }

    /**
     * @return binlog position
     */
    public long getPosition() {
        return position;
    }

    /**
     * @param position binlog position
     */
    public void setPosition(long position) {
        this.position = position;
    }

    /**
     * @return GTID set
     */
    public String getGtid() {
        return gtid;
    }

    /**
     * @param gtid GTID set
     */
    public void setGtid(String gtid) {
        this.gtid = gtid;
    }

    /**
     * @return event timestamp (epoch millis)
     */
    public long getEventTs() {
        return eventTs;
    }

    /**
     * @param eventTs event timestamp (epoch millis)
     */
    public void setEventTs(long eventTs) {
        this.eventTs = eventTs;
    }

    /**
     * @return whether this offset is usable
     */
    public boolean isValid() {
        return file != null && !file.isBlank() && position > 0;
    }

    @Override
    public String toString() {
        return "BinlogOffset{file='" + file + "', position=" + position + ", gtid='" + gtid + "', eventTs=" + eventTs
                + '}';
    }
}
