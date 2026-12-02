package com.dyrnq.cdc.mysql;

import java.io.Serializable;

/**
 * Placeholder value for "this column is not present in the current row image".
 *
 * <p>With {@code binlog_row_image=MINIMAL} (or when an UPDATE carries only some columns),
 * the columns missing from the row array are padded with this placeholder, so that the
 * "row array index == table column index" invariant holds and no silent misalignment occurs.
 *
 * <p>Difference from {@code null}: {@code null} means "the column is present but its value is NULL",
 * while {@link AbsentValue#INSTANCE} means "the column did not appear in the row image at all".
 */
public final class AbsentValue implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Singleton.
     */
    public static final AbsentValue INSTANCE = new AbsentValue();

    private AbsentValue() {}

    private Object readResolve() {
        return INSTANCE;
    }

    @Override
    public String toString() {
        return "<absent>";
    }
}
