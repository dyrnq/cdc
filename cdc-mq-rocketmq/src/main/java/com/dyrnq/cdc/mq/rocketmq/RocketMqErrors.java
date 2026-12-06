package com.dyrnq.cdc.mq.rocketmq;

import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.remoting.protocol.ResponseCode;

/**
 * The failures of RocketMQ that a retry cannot fix.
 *
 * <p>A delivery that fails because the broker is unreachable comes back on its own. A delivery
 * that fails because the broker **refused the message** does not: the message is bigger than the
 * broker accepts, the client is not allowed to write to the topic. Retrying them for ever blocks
 * the capture, so they are told apart.
 *
 * <p>The list is deliberately short: a failure that is not on it is treated as a failure that a
 * retry can fix. Being wrong in that direction costs a retry, being wrong in the other direction
 * stops a capture that could have gone on. The failure of the name server ({@code No route info of
 * this topic}) is therefore **not** on it: the name server can be down, and the same message is
 * the answer then.
 */
final class RocketMqErrors {

    private RocketMqErrors() {}

    /**
     * Whether the failure will still be there on the next attempt.
     *
     * @param error the failure of the delivery
     * @return whether it is permanent
     */
    static boolean isPermanent(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof MQClientException && isPermanentCode(((MQClientException) cause).getResponseCode())) {
                return true;
            }
            if (cause instanceof MQBrokerException && isPermanentCode(((MQBrokerException) cause).getResponseCode())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the answer of the broker is a refusal that a retry cannot fix.
     *
     * <p>{@code MESSAGE_ILLEGAL}: the message is bigger than the broker accepts (the client
     * refuses it too, it checks the size itself), or it is not a message the broker accepts.
     * {@code NO_PERMISSION}: the client is not allowed to write to the topic.
     *
     * @param code the code of the answer of the broker
     * @return whether it is permanent
     */
    private static boolean isPermanentCode(int code) {
        return code == ResponseCode.MESSAGE_ILLEGAL || code == ResponseCode.NO_PERMISSION;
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
