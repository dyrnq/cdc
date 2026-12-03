package com.dyrnq.cdc.spi.sink;

/**
 * The report of the changes that a landing dropped on purpose.
 *
 * <p>A landing that skips a change (a row that does not fit the destination, and that its own
 * policy skips) tells the sink about it, so that the change is written to the dead letter: a
 * change that is dropped has to be found again.
 *
 * <p>The handler is given to the landing in its {@link SinkContext}.
 */
@FunctionalInterface
public interface SkippedRecordHandler {

    /**
     * The handler of a landing that has no report: it does nothing.
     *
     * <p>The context of a landing always carries a handler, so that an implementation can report
     * a change that it drops without checking anything.
     */
    SkippedRecordHandler NOOP = (record, reason) -> {};

    /**
     * Reports a change that was dropped.
     *
     * @param record the change that was dropped
     * @param reason why it was dropped
     */
    void onSkipped(SinkRecord record, String reason);
}
