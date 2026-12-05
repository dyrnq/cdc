package com.dyrnq.cdc.spi.offset;

/**
 * Thrown when the offset storage has been reset: the record that holds the offset is gone, but
 * the record that holds the term (the fencing token) is still there.
 *
 * <p>The two records are separate on purpose (see the shared offset storages): the term is the
 * fencing token, and it has to outlive the backup and the restore of the offset. A missing offset
 * record is then not the first start of a capture, it is a storage that has been emptied (or
 * restored from an old backup) behind the back of the capture.
 *
 * <p>The capture does not know where it is any more, so it does not write an offset: the
 * exception stops the delivery and the takeover, and it says what has to be repaired. The
 * operator either restores the record of the offset, or empties the record of the term as well:
 * the capture then starts from the beginning, and the window that was lost is lost.
 */
public class OffsetStoreResetException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message the reason why the storage cannot be used
     */
    public OffsetStoreResetException(String message) {
        super(message);
    }

    /**
     * @param message the reason why the storage cannot be used
     * @param cause   the failure of the storage
     */
    public OffsetStoreResetException(String message, Throwable cause) {
        super(message, cause);
    }
}
