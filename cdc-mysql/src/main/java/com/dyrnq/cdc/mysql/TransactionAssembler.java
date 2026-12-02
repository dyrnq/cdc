package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.List;
import com.dyrnq.cdc.model.CdcRecord;

/**
 * Transaction boundary assembler.
 *
 * <p>The binlog row events arrive "row by row", but the downstream needs them "transaction by
 * transaction": all the rows of a transaction are either all visible or all invisible. So we
 * buffer per transaction here and flush the whole buffer at the commit point
 * ({@code XID} event / {@code COMMIT}).
 *
 * <p>Transaction start points:
 * <ul>
 *     <li>a {@code QUERY} event whose SQL is {@code BEGIN} - MySQL writes this event for
 *         <b>all</b> row transactions, regardless of {@code gtid_mode}
 *         (Canal / Debezium rely on it as well);</li>
 *     <li>fallback: a {@code GTID} event does <b>not</b> open a transaction, it is only used to
 *         tag the records with the GTID.</li>
 * </ul>
 *
 * <p>Why a GTID event does not open a transaction: a pure DDL statement of MySQL
 * ({@code ALTER} / {@code CREATE} and so on) is written to the binlog as {@code QUERY(DDL)}
 * <b>with no {@code XID} event after it</b> (a DDL is implicitly committed, the transaction
 * number is written into the Query event itself). If a GTID event were used to open the
 * transaction, that DDL record would stay stuck in the buffer forever, until the next
 * transaction flushed it out - in other words the <b>DDL would be lost</b>.
 */
public class TransactionAssembler {

    private final List<CdcRecord> pending = new ArrayList<>();

    private boolean open;

    private String gtid = "";

    /**
     * Opens a transaction.
     *
     * <p>If the previous transaction never reached its commit point (the connection was killed,
     * the server aborted abnormally), the records in the buffer must not be silently dropped.
     * After a reconnect the interrupted transaction is read again from its beginning, so the
     * buffer is discarded ({@link #reset()}); when the stream goes on in the same connection, the
     * leftovers are flushed out here instead: the worst case is that the downstream sees
     * duplicates instead of losing data.
     *
     * @param gtid the current GTID, an empty string when GTID is not enabled
     * @return the leftover records of the previous transaction; empty in the normal case
     */
    public List<CdcRecord> begin(String gtid) {
        List<CdcRecord> out = new ArrayList<>(pending);
        pending.clear();
        this.gtid = gtid == null ? "" : gtid;
        this.open = true;
        return out;
    }

    /**
     * @return whether a transaction is in progress
     */
    public boolean isOpen() {
        return open;
    }

    /**
     * @return the GTID of the current transaction
     */
    public String gtid() {
        return gtid;
    }

    /**
     * Appends a record to the current transaction.
     *
     * @param record change record
     */
    public void add(CdcRecord record) {
        pending.add(record);
    }

    /**
     * @return the number of records buffered by the current transaction
     */
    public int pendingCount() {
        return pending.size();
    }

    /**
     * Commits the transaction and flushes all the buffered records.
     *
     * @return the records of the transaction
     */
    public List<CdcRecord> commit() {
        List<CdcRecord> out = new ArrayList<>(pending);
        pending.clear();
        open = false;
        return out;
    }

    /**
     * Rolls the transaction back and discards the buffer.
     */
    public void rollback() {
        pending.clear();
        open = false;
    }

    /**
     * Discards the records of the current transaction, without closing it.
     *
     * <p>It is used when the connection breaks in the middle of a transaction: the transaction is
     * read again from its beginning after the reconnect, so the records that are buffered would
     * be published twice.
     */
    public void reset() {
        pending.clear();
    }
}
