package com.dyrnq.cdc.spi.offset;

/**
 * Thrown when an offset write is rejected because the writer has been fenced out.
 *
 * <p>The shared offset storages keep a fencing token (an epoch) that is bumped every time a new
 * leader takes over. A leader that has been replaced writes with the old token, the storage
 * rejects the write and throws this exception: the publisher then stops instead of overwriting the
 * offset of the new leader.
 */
public class OffsetFencedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public OffsetFencedException(String message) {
        super(message);
    }

    public OffsetFencedException(String message, Throwable cause) {
        super(message, cause);
    }
}
