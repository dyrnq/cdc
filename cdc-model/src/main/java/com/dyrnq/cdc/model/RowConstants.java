package com.dyrnq.cdc.model;

/**
 * Reserved column names inside the row data.
 */
public final class RowConstants {

    /**
     * Materialization time (epoch millis); always the last key of the row.
     *
     * <p>The name is part of the wire contract: it is the last key of every row.
     */
    public static final String SYNC_TS = "f_ts";

    private RowConstants() {}
}
