package com.dyrnq.cdc.model;

/**
 * Reserved column names inside the row data.
 */
public final class RowConstants {

    /**
     * The timestamp of the materialization (epoch millis); always the last key of the row.
     *
     * <p>The name is part of the wire contract: it is the last key of every row. It carries the
     * technical prefix ({@code __cdc_}), like the other technical names of the protocol
     * ({@code __cdc_key}), because a column of the source can have any name: the name of a
     * column of the source is never replaced by the timestamp of the materialization.
     */
    public static final String SYNC_TS = "__cdc_f_ts";

    /**
     * The name the captures of the older versions used for the timestamp of the materialization.
     *
     * <p>A column of the source can have that name, so the value under that name is the
     * timestamp of the materialization only when the source has no column of that name.
     */
    public static final String LEGACY_SYNC_TS = "f_ts";

    private RowConstants() {}
}
