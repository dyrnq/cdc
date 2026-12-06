package com.dyrnq.cdc.spi.mq;

/**
 * A message that will never be delivered: the broker refused it for good.
 *
 * <p>Some failures of a delivery cannot be fixed by a retry: a record that is bigger than the
 * broker accepts, a topic the client is not allowed to write to, a topic whose name the broker
 * does not accept. Retrying them for ever blocks the capture: the queue fills up, the binlog
 * thread blocks and the binlog of the source piles up (until the source purges it, and then the
 * data is gone).
 *
 * <p>The producer throws this exception to tell the two apart: the capture stops the delivery
 * instead of retrying for ever. Nothing is lost that way: the offset does not move past the
 * batch, so the batch is replayed once the problem has been repaired.
 *
 * <p>It is an unchecked exception, so that an implementation can throw it from wherever the
 * failure is detected (the send of the record, the check of its delivery).
 */
public class UndeliverableMessageException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * The message that will never be delivered.
     */
    private final MqMessage message;

    /**
     * Creates the exception.
     *
     * @param message the message that will never be delivered
     * @param reason  why the message will never be delivered
     * @param cause   the failure of the broker, {@code null} when there is none
     */
    public UndeliverableMessageException(MqMessage message, String reason, Throwable cause) {
        super(describe(message, reason), cause);
        this.message = message;
    }

    /**
     * @return the message that will never be delivered
     */
    public MqMessage message() {
        return message;
    }

    /**
     * @return the topic of the message, {@code null} when there is no message
     */
    public String topic() {
        return message == null ? null : message.getTopic();
    }

    /**
     * @return the key of the message, {@code null} when there is no message
     */
    public String key() {
        return message == null ? null : message.getKey();
    }

    /**
     * Describes the message and the reason, so that the log says which record it is about.
     *
     * @param message the message
     * @param reason  the reason
     * @return the description
     */
    private static String describe(MqMessage message, String reason) {
        StringBuilder text = new StringBuilder();
        if (message != null && message.getTopic() != null) {
            text.append("the message of the topic ").append(message.getTopic());
            if (message.getKey() != null && !message.getKey().isEmpty()) {
                text.append(" (key ").append(message.getKey()).append(')');
            }
            text.append(": ");
        }
        text.append(reason == null ? "the broker refused it" : reason);
        return text.toString();
    }
}
