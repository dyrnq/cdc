package com.dyrnq.cdc.capture;

/**
 * The start position of the capture is not on the source any more.
 *
 * <p>The source purges its binlog files (the retention, a {@code PURGE BINARY LOGS}, a
 * {@code RESET MASTER}), and the file of the position is then not in the index of the files any
 * more. The increments that were written after that position cannot be read by any tool: the
 * window has to be loaded again (a snapshot of the source) before the capture can go on.
 *
 * <p>The exception is a {@link IllegalStateException} (the capture does not start), and it is a
 * type of its own because the failure cannot be retried: the position of the group of replicas is
 * the same one, so every replica of the HA mode fails the same way.
 */
public class PurgedBinlogException extends IllegalStateException {

    /**
     * @param message the reason of the failure
     */
    public PurgedBinlogException(String message) {
        super(message);
    }
}
