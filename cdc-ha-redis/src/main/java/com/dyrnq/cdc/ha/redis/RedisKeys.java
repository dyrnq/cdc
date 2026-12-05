package com.dyrnq.cdc.ha.redis;

/**
 * The layout of the Redis keys.
 *
 * <p>Three kinds of keys are used:
 *
 * <pre>{@code
 * cdc:offset:10.0.0.9:3306     the shared offset (a hash)
 * cdc:term:10.0.0.9:3306       the token of the leadership (a number)
 * cdc:lock:cdc-capture:10.0.0.9:3306    the lock of the election (a string with a lease)
 * }</pre>
 *
 * <p>The token of the leadership is a key of its own, so that it does not travel with the backup
 * of the offset.
 *
 * <p>Redis keys are binary safe, so the identity of a source ({@code 10.0.0.9:3306}) and the name
 * of the lock ({@code cdc-capture:10.0.0.9:3306}) are used as they are - only the characters that
 * would make the key unreadable are replaced.
 */
public final class RedisKeys {

    /**
     * The prefix of the keys that hold an offset.
     */
    public static final String OFFSET_PREFIX = "cdc:offset:";

    /**
     * The prefix of the keys that hold the token of the leadership.
     */
    public static final String TERM_PREFIX = "cdc:term:";

    /**
     * The prefix of the keys that hold a lock.
     */
    public static final String LOCK_PREFIX = "cdc:lock:";

    private RedisKeys() {}

    /**
     * Builds the key of the offset of a source.
     *
     * @param sourceId the identity of the stream, e.g. {@code 10.0.0.9:3306}
     * @return the key, e.g. {@code cdc:offset:10.0.0.9:3306}
     */
    public static String offsetKey(String sourceId) {
        return OFFSET_PREFIX + segment(sourceId);
    }

    /**
     * Builds the key of the token of the leadership of a source.
     *
     * @param sourceId the identity of the stream, e.g. {@code 10.0.0.9:3306}
     * @return the key, e.g. {@code cdc:term:10.0.0.9:3306}
     */
    public static String termKey(String sourceId) {
        return TERM_PREFIX + segment(sourceId);
    }

    /**
     * Builds the key of the lock of an election.
     *
     * @param lockName the name of the resource that is competed for, e.g.
     *                 {@code cdc-capture:10.0.0.9:3306}
     * @return the key, e.g. {@code cdc:lock:cdc-capture:10.0.0.9:3306}
     */
    public static String lockKey(String lockName) {
        return LOCK_PREFIX + segment(lockName);
    }

    /**
     * Makes a value usable as the tail of a key.
     *
     * <p>The value comes from the configuration (the identity of the source, the name of the
     * lock), so the control characters are replaced instead of trusted: they would make the key
     * unreadable in the {@code redis-cli} and in the logs.
     *
     * @param value the value
     * @return a safe tail
     */
    public static String segment(String value) {
        if (value == null || value.isBlank()) {
            return "_";
        }
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7f) {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        String segment = sb.toString().trim();
        return segment.isEmpty() ? "_" : segment;
    }
}
