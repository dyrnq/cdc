package com.dyrnq.cdc.mysql;

/**
 * The state of one XA transaction.
 *
 * <p>An XA transaction is spread over the binlog: the rows of it are written by the branch
 * ({@code XA START} ... {@code XA END}) and the transaction itself is committed (or rolled back)
 * by a later statement. The rows are therefore buffered until the commit, and every XA
 * transaction has its own buffer: the rows of two XA transactions are never mixed, and the rows
 * of an XA transaction are never mixed with the rows of a plain transaction.
 *
 * <p>The buffer of a transaction that is prepared but not committed yet holds the rows that the
 * capture has to read again after a reconnect: the transaction is not complete in the source
 * either.
 */
final class XaTransaction {

    /**
     * The identity of the transaction (the format id and the bytes of its identifier).
     */
    private final String key;

    /**
     * The rows of the transaction, buffered until it is committed.
     */
    private final TransactionAssembler assembler;

    /**
     * The file of the binlog the transaction starts in.
     */
    private String file;

    /**
     * The position of the event the transaction starts at.
     */
    private long position;

    /**
     * The GTID of the transaction that carries the rows.
     */
    private String gtid = "";

    /**
     * The GTID of the transaction that carries the prepare.
     *
     * <p>It is not executed when the prepare is read: the transaction is not committed yet, and
     * its rows have to be read again after a reconnect. It is executed when the transaction is
     * committed (or rolled back), so that the server does not send it again.
     */
    private String prepareGtid = "";

    /**
     * Whether the transaction is prepared.
     */
    private boolean prepared;

    XaTransaction(String key, long maxBytes) {
        this.key = key;
        this.assembler = new TransactionAssembler(maxBytes);
    }

    /**
     * Opens the transaction.
     *
     * @param file     the file of the binlog the transaction starts in
     * @param position the position of the event the transaction starts at
     * @param gtid     the GTID of the transaction
     */
    void start(String file, long position, String gtid) {
        this.file = file;
        this.position = position;
        this.gtid = gtid == null ? "" : gtid;
        this.assembler.begin(this.gtid);
    }

    /**
     * Marks the transaction as prepared: its rows are not published, they wait for the commit.
     *
     * @param gtid the GTID of the transaction that carries the prepare
     */
    void prepared(String gtid) {
        this.prepared = true;
        this.prepareGtid = gtid == null ? "" : gtid;
    }

    /**
     * @return whether the transaction is prepared
     */
    boolean prepared() {
        return prepared;
    }

    /**
     * @return the GTID of the transaction that carries the prepare
     */
    String prepareGtid() {
        return prepareGtid;
    }

    /**
     * @return the GTID of the transaction that carries the rows
     */
    String gtid() {
        return gtid;
    }

    /**
     * @return the file of the binlog the transaction starts in
     */
    String file() {
        return file;
    }

    /**
     * @return the position of the event the transaction starts at
     */
    long position() {
        return position;
    }

    /**
     * @return the buffer of the rows of the transaction
     */
    TransactionAssembler assembler() {
        return assembler;
    }

    /**
     * @return the identity of the transaction
     */
    String key() {
        return key;
    }
}
