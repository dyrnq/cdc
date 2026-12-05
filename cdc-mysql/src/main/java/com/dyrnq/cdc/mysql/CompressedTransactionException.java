package com.dyrnq.cdc.mysql;

/**
 * A transaction of the source is compressed.
 *
 * <p>The source that runs with {@code binlog_transaction_compression=ON} writes a whole transaction
 * as one event of the binlog (the type 40, {@code TRANSACTION_PAYLOAD}), and the events of the
 * transaction are inside it. The capture cannot read them: the connector decodes the events of a
 * compressed transaction with its own deserializers, not with the ones of this project, so the rows
 * of the transaction would be decoded by other rules (the precision of the TIME and the DATETIME,
 * for instance) - and a transaction that is read half way would be published without the rows that
 * were not decoded.
 *
 * <p>Such a transaction is not consumed: the capture is blocked on it (the offset does not move
 * past it, the transaction is read again) and says why. The capture does not start at all when the
 * source compresses its transactions: it reads the option of the source when it starts (see
 * {@code CaptureService}).
 */
public class CompressedTransactionException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates the exception.
     *
     * @param message why the transaction cannot be read
     */
    public CompressedTransactionException(String message) {
        super(message);
    }
}
