package com.dyrnq.cdc.sink;

import java.io.IOException;

/**
 * A message of the queue that cannot be decoded.
 *
 * <p>The message is broken for good, so retrying it never succeeds. The exception is thrown when
 * the policy of the poison messages is {@code block}: the batch is then retried in place and the
 * partition waits for an operator. With the policy {@code skip} (the default) the message is
 * skipped instead, and this exception is not thrown.
 */
class PoisonMessageException extends IOException {

    private static final long serialVersionUID = 1L;

    /**
     * The topic of the message.
     */
    private final String topic;

    /**
     * The key of the message.
     */
    private final String key;

    /**
     * Whether the message could not be written to the dead letter.
     */
    private final boolean deadLetter;

    PoisonMessageException(String topic, String key, String reason) {
        this(topic, key, reason, false);
    }

    PoisonMessageException(String topic, String key, String reason, boolean deadLetter) {
        super("the message of the topic '" + topic + "' (key=" + key + ") cannot be decoded: " + reason);
        this.topic = topic == null ? "" : topic;
        this.key = key == null ? "" : key;
        this.deadLetter = deadLetter;
    }

    /**
     * @return whether the message could not be written to the dead letter: the dead letter is
     *         the last copy of a message that is skipped, so the batch waits for it
     */
    boolean deadLetterFailure() {
        return deadLetter;
    }

    /**
     * @return the topic of the message
     */
    String topic() {
        return topic;
    }

    /**
     * @return the key of the message
     */
    String key() {
        return key;
    }
}
