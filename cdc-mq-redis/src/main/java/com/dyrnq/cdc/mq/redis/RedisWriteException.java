package com.dyrnq.cdc.mq.redis;

/**
 * A message of a batch that was not written into Redis.
 *
 * <p>The client of Redis does not throw the error of a command of a pipeline: it catches it and
 * puts the exception into the list of the answers. A failed XADD is therefore invisible unless the
 * answers are looked at one by one, and the message that was not written has to be named, so that
 * the failure can be told apart from the other ones.
 */
class RedisWriteException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    /**
     * The index of the message that was not written.
     */
    private final int index;

    /**
     * Creates the exception.
     *
     * @param message the reason why the message was not written
     * @param index   the index of the message that was not written (-1 when it is not known)
     * @param cause   the failure of the server, {@code null} when there is none
     */
    RedisWriteException(String message, int index, Throwable cause) {
        super(message, cause);
        this.index = index;
    }

    /**
     * @return the index of the message that was not written (-1 when it is not known)
     */
    int index() {
        return index;
    }
}
