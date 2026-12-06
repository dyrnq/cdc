package com.dyrnq.cdc.mq.redis;

import java.util.Locale;
import java.util.Set;
import redis.clients.jedis.exceptions.JedisAccessControlException;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The failures of Redis that a retry cannot fix.
 *
 * <p>A delivery that fails because the server is not there comes back on its own. A delivery that
 * fails because the server **refused the message** does not: the credentials are wrong, the key
 * of the stream holds another type, the server is a read only replica. Retrying them for ever
 * blocks the capture, so they are told apart.
 *
 * <p>The list is deliberately short: a failure that is not on it is treated as a failure that a
 * retry can fix. Being wrong in that direction costs a retry, being wrong in the other direction
 * stops a capture that could have gone on.
 */
final class RedisErrors {

    /**
     * The codes of the errors of Redis that a retry cannot fix.
     *
     * <p>{@code WRONGTYPE}: the key of the stream holds another type (a string, a list, ...) —
     * the key has to be removed or another prefix has to be used. {@code READONLY}: the server is
     * a replica, and a replica does not accept the writes.
     */
    private static final Set<String> PERMANENT_CODES = Set.of("WRONGTYPE", "READONLY");

    private RedisErrors() {}

    /**
     * Whether the failure will still be there on the next attempt.
     *
     * @param error the failure of the delivery
     * @return whether it is permanent
     */
    static boolean isPermanent(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof JedisAccessControlException) {
                // The credentials are refused (NOAUTH, WRONGPASS, NOPERM): the client of Redis
                // throws this one for them.
                return true;
            }
            if (cause instanceof JedisDataException && PERMANENT_CODES.contains(codeOf(cause.getMessage()))) {
                // The server refused the command itself (the key holds another type, the server
                // is a replica).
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
            return "Redis refused it";
        }
        String message = error.getMessage();
        return message == null || message.isBlank() ? error.getClass().getSimpleName() : message;
    }

    /**
     * The code of an error of Redis.
     *
     * <p>The client of Redis does not keep the code of the error apart: the message of the reply
     * of the server starts with it ({@code WRONGTYPE Operation against a key holding the wrong
     * kind of value}).
     *
     * @param message the message of the error
     * @return the code, empty when the message does not carry one
     */
    private static String codeOf(String message) {
        if (message == null) {
            return "";
        }
        int space = message.indexOf(' ');
        String code = space < 0 ? message : message.substring(0, space);
        return code.trim().toUpperCase(Locale.ROOT);
    }
}
