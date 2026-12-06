package com.dyrnq.cdc.mq.kafka;

import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;

/**
 * The failures of Kafka that a retry cannot fix.
 *
 * <p>A delivery that fails because the broker is unreachable comes back on its own. A delivery
 * that fails because the broker **refused the record** does not: the record is too big for the
 * broker, the client is not allowed to write to the topic, the credentials are refused, the name
 * of the topic is not acceptable. Retrying them for ever blocks the capture, so they are told
 * apart.
 *
 * <p>The list is deliberately short: a failure that is not on it is treated as a failure that a
 * retry can fix. Being wrong in that direction costs a retry, being wrong in the other direction
 * stops a capture that could have gone on.
 */
final class KafkaErrors {

    private KafkaErrors() {}

    /**
     * Whether the failure will still be there on the next attempt.
     *
     * @param error the failure of the delivery
     * @return whether it is permanent
     */
    static boolean isPermanent(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof RecordTooLargeException
                    || cause instanceof RecordBatchTooLargeException
                    || cause instanceof AuthorizationException
                    || cause instanceof AuthenticationException
                    || cause instanceof InvalidTopicException) {
                return true;
            }
        }
        return false;
    }

    /**
     * The reason of a failure, for the log and for the operator.
     *
     * @param error the failure of the delivery
     * @return the reason
     */
    static String reasonOf(Throwable error) {
        if (error == null) {
            return "the broker refused it";
        }
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.getClass().getSimpleName() : message;
    }
}
