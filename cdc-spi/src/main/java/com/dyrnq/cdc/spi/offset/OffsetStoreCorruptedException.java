package com.dyrnq.cdc.spi.offset;

/**
 * Thrown when a storage holds an offset that cannot be used.
 *
 * <p>It is not the same as "there is no offset": an empty storage is the first start of a capture,
 * a storage that cannot be read is a failure that an operator has to look at. A capture that
 * treats a corrupted storage as an empty one starts at the current position of the source and
 * skips everything that was written in between - the data is lost without a trace. The capture
 * therefore catches this exception and applies the policy of a corrupted offset
 * ({@code cdc.capture.offset-corrupt-policy}).
 */
public class OffsetStoreCorruptedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public OffsetStoreCorruptedException(String message) {
        super(message);
    }

    public OffsetStoreCorruptedException(String message, Throwable cause) {
        super(message, cause);
    }
}
