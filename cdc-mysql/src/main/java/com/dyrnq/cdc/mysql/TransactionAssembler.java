package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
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
 *
 * <p>The buffer holds a whole transaction, so its size is what the memory of the capture depends
 * on. A limit ({@code cdc.capture.mysql.max-transaction-bytes}) stops the capture on a
 * transaction that is bigger than that instead of letting it die with an
 * {@code OutOfMemoryError}.
 */
public class TransactionAssembler {

    /**
     * The size of a record itself, without the values it holds.
     */
    private static final long RECORD_OVERHEAD = 64L;

    /**
     * The size of an entry of a row (the entry of the map and the name of the column).
     */
    private static final long ENTRY_OVERHEAD = 48L;

    /**
     * The size of a value that is not a string (a number, a boolean).
     */
    private static final long SMALL_VALUE_OVERHEAD = 32L;

    /**
     * The buffer of the current transaction.
     *
     * <p>It is not final: the buffer is <b>handed over</b> when the transaction is committed (a
     * transaction of a million rows is a million references, copying them is a waste of time and
     * of memory), and a new one takes its place.
     */
    private List<CdcRecord> pending = new ArrayList<>();

    /**
     * The estimated size of the buffer (bytes).
     */
    private long pendingBytes;

    /**
     * The limit of the size of a transaction (bytes); 0 means no limit.
     */
    private final long maxBytes;

    private boolean open;

    private String gtid = "";

    /**
     * Creates an assembler without a limit.
     */
    public TransactionAssembler() {
        this(0L);
    }

    /**
     * Creates an assembler.
     *
     * @param maxBytes the limit of the size of a transaction (bytes), 0 means no limit
     */
    public TransactionAssembler(long maxBytes) {
        this.maxBytes = maxBytes;
    }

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
        List<CdcRecord> out = pending;
        pending = new ArrayList<>();
        pendingBytes = 0L;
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
     * @throws TransactionTooLargeException when the transaction is bigger than the limit
     */
    public void add(CdcRecord record) {
        pending.add(record);
        pendingBytes += estimate(record);
        if (maxBytes > 0L && pendingBytes > maxBytes) {
            throw new TransactionTooLargeException(maxBytes, pendingBytes, pending.size());
        }
    }

    /**
     * @return the number of records buffered by the current transaction
     */
    public int pendingCount() {
        return pending.size();
    }

    /**
     * @return the estimated size of the buffer (bytes)
     */
    public long pendingBytes() {
        return pendingBytes;
    }

    /**
     * The buffer of the current transaction.
     *
     * <p>It is here for the tests: the buffer is handed over when the transaction is committed,
     * and the test says so.
     *
     * @return the buffer
     */
    List<CdcRecord> buffer() {
        return pending;
    }

    /**
     * Commits the transaction and flushes all the buffered records.
     *
     * <p>The buffer is handed over: it is not copied, a new (empty) one takes its place.
     *
     * @return the records of the transaction
     */
    public List<CdcRecord> commit() {
        List<CdcRecord> out = pending;
        pending = new ArrayList<>();
        pendingBytes = 0L;
        open = false;
        return out;
    }

    /**
     * Rolls the transaction back and discards the buffer.
     */
    public void rollback() {
        pending = new ArrayList<>();
        pendingBytes = 0L;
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
        pending = new ArrayList<>();
        pendingBytes = 0L;
    }

    /**
     * Estimates the size of a record in memory (bytes).
     *
     * <p>The estimate does not have to be exact: it only has to tell a transaction that is too
     * big from one that fits.
     *
     * @param record the record
     * @return the estimated size (bytes)
     */
    private static long estimate(CdcRecord record) {
        long size = RECORD_OVERHEAD;
        size += estimateRow(record.getRow());
        size += estimateRow(record.getBefore());
        return size;
    }

    /**
     * Estimates the size of a row in memory (bytes).
     *
     * @param row the row, may be {@code null}
     * @return the estimated size (bytes)
     */
    private static long estimateRow(Map<String, Object> row) {
        if (row == null || row.isEmpty()) {
            return 0L;
        }
        long size = 0L;
        for (Map.Entry<String, Object> e : row.entrySet()) {
            size += ENTRY_OVERHEAD + e.getKey().length() * 2L;
            size += valueSize(e.getValue());
        }
        return size;
    }

    /**
     * Estimates the size of a value in memory (bytes).
     *
     * @param value the value, may be {@code null}
     * @return the estimated size (bytes)
     */
    private static long valueSize(Object value) {
        if (value == null) {
            return 4L;
        }
        if (value instanceof String s) {
            // a char is two bytes in the heap of the JVM
            return SMALL_VALUE_OVERHEAD + s.length() * 2L;
        }
        if (value instanceof byte[] bytes) {
            return SMALL_VALUE_OVERHEAD + bytes.length;
        }
        if (value instanceof Map<?, ?> map) {
            long size = 0L;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                size += ENTRY_OVERHEAD + String.valueOf(e.getKey()).length() * 2L;
                size += valueSize(e.getValue());
            }
            return size;
        }
        if (value instanceof Collection<?> collection) {
            long size = 0L;
            for (Object item : collection) {
                size += valueSize(item);
            }
            return size;
        }
        return SMALL_VALUE_OVERHEAD;
    }
}
