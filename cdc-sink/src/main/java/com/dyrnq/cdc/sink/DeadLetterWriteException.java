package com.dyrnq.cdc.sink;

/**
 * Thrown when a change cannot be written to the dead letter.
 *
 * <p>The dead letter is the <b>last copy</b> of a change that the sink drops: it is the reason why
 * the sink is allowed to skip it. When the write fails, the change must therefore not be dropped
 * either — it stays where it is, so that it is not lost. The caller turns this into a blocked
 * batch (the offset is not committed, the partition waits for an operator).
 */
class DeadLetterWriteException extends RuntimeException {

    /**
     * @param message the reason why the write failed
     * @param cause   the failure
     */
    DeadLetterWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
