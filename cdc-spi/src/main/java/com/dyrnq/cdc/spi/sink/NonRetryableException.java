package com.dyrnq.cdc.spi.sink;

/**
 * The landing of a change failed for good: the change will never land, whatever the number of
 * retries.
 *
 * <p>A landing fails for two kinds of reasons:
 *
 * <ul>
 *     <li>the destination is busy, the network is broken, a lock is held: the failure is
 *         <b>transient</b> and a retry can succeed. The sink retries the batch in place, the
 *         offset is not committed and nothing is lost;</li>
 *     <li>the change does not fit the destination (a value that is too long, a constraint that
 *         is broken, a column that does not exist): the failure is <b>permanent</b> and a retry
 *         fails in the same way. The sink retries such a batch in place, and it waits for an
 *         operator (the partition does not move on).</li>
 * </ul>
 *
 * <p>An implementation that can tell the two apart throws this exception for the second kind: the
 * change it carries is the one that cannot be landed, so that the sink can write it to the dead
 * letter instead of losing it.
 *
 * <p>It is an unchecked exception, so that an implementation can throw it from wherever the
 * failure is detected (a batch that failed as a whole, a row that failed on its own).
 */
public class NonRetryableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * The change that cannot be landed, {@code null} when the implementation cannot tell which
     * one it is.
     */
    private final SinkRecord record;

    /**
     * @param record  the change that cannot be landed, may be {@code null}
     * @param message the reason why it cannot be landed
     */
    public NonRetryableException(SinkRecord record, String message) {
        super(message);
        this.record = record;
    }

    /**
     * @param record  the change that cannot be landed, may be {@code null}
     * @param message the reason why it cannot be landed
     * @param cause   the failure of the destination
     */
    public NonRetryableException(SinkRecord record, String message, Throwable cause) {
        super(message, cause);
        this.record = record;
    }

    /**
     * @return the change that cannot be landed, {@code null} when the implementation cannot tell
     *         which one it is
     */
    public SinkRecord record() {
        return record;
    }
}
