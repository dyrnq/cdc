package com.dyrnq.cdc.mysql;

/**
 * A transaction of the source is bigger than the limit of the capture.
 *
 * <p>The capture buffers a whole transaction in memory (the rows of a transaction are either all
 * visible or all invisible on the sink side), so a transaction that is bigger than the heap of
 * the capture cannot be read: the process would die with an {@code OutOfMemoryError}, and it would
 * die again on the same transaction after every restart (the offset does not move past it).
 *
 * <p>Such a transaction is not consumed: the capture is blocked on it (the offset does not move
 * past it, the transaction is read again) and says why. The operator has to raise the limit
 * ({@code cdc.capture.mysql.max-transaction-bytes}) or to leave that table out.
 */
public class TransactionTooLargeException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * The limit of the size of a transaction (bytes).
     */
    private final long limit;

    /**
     * The size of the transaction when the limit was reached (bytes, estimated).
     */
    private final long size;

    /**
     * The number of the rows of the transaction.
     */
    private final int rows;

    /**
     * Creates the exception.
     *
     * @param limit the limit of the size of a transaction (bytes)
     * @param size  the size of the transaction (bytes, estimated)
     * @param rows  the number of the rows of the transaction
     */
    public TransactionTooLargeException(long limit, long size, int rows) {
        super("the transaction is bigger than the limit: about " + size + " bytes in " + rows + " rows, the limit is "
                + limit + " bytes (cdc.capture.mysql.max-transaction-bytes)");
        this.limit = limit;
        this.size = size;
        this.rows = rows;
    }

    /**
     * @return the limit of the size of a transaction (bytes)
     */
    public long limit() {
        return limit;
    }

    /**
     * @return the size of the transaction (bytes, estimated)
     */
    public long size() {
        return size;
    }

    /**
     * @return the number of the rows of the transaction
     */
    public int rows() {
        return rows;
    }
}
