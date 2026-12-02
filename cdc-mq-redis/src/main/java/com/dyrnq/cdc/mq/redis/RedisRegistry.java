package com.dyrnq.cdc.mq.redis;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The registry of the topics that have been published.
 *
 * <p>Redis has no topic directory: the registry is the sorted set the producers write the topics
 * into and the consumers read the topics of a subscription pattern from. The score of a topic is
 * the time of its last message, so the topics that are not published any more can be cleaned up -
 * a plain set would keep every topic that ever existed.
 *
 * <p>The registry of an installation that was created before the sorted set (a plain set) is
 * converted on the fly: the topics of the old set keep their place, they only get the time of
 * the conversion as their score.
 */
final class RedisRegistry {

    private RedisRegistry() {}

    /**
     * Write the topics into the registry.
     *
     * <p>The time of the topics that are already there is refreshed, so that a topic that is
     * still published stays in the registry.
     *
     * @param jedis  the connection
     * @param key    the key of the registry
     * @param topics the topics of the batch
     */
    static void publish(Jedis jedis, String key, Collection<String> topics) {
        if (topics.isEmpty()) {
            return;
        }
        double now = System.currentTimeMillis();
        Map<String, Double> members = new LinkedHashMap<>();
        for (String topic : topics) {
            members.put(topic, now);
        }
        try {
            jedis.zadd(key, members);
        } catch (JedisDataException e) {
            if (!isWrongType(e)) {
                throw e;
            }
            convert(jedis, key, now);
            jedis.zadd(key, members);
        }
    }

    /**
     * Read the topics that have been published recently.
     *
     * @param jedis  the connection
     * @param key    the key of the registry
     * @param ttlMs  how long a topic stays in the registry after its last message, 0 when it
     *               stays forever
     * @return the topics
     */
    static Set<String> read(Jedis jedis, String key, long ttlMs) {
        long min = ttlMs <= 0 ? 0L : System.currentTimeMillis() - ttlMs;
        try {
            return new LinkedHashSet<>(jedis.zrangeByScore(key, Long.toString(min), "+inf"));
        } catch (JedisDataException e) {
            if (!isWrongType(e)) {
                throw e;
            }
            convert(jedis, key, System.currentTimeMillis());
            return new LinkedHashSet<>(jedis.zrangeByScore(key, Long.toString(min), "+inf"));
        }
    }

    /**
     * Drop the topics that have not been published for a while.
     *
     * @param jedis the connection
     * @param key   the key of the registry
     * @param ttlMs how long a topic stays in the registry after its last message, 0 when it stays
     *              forever
     * @return the number of the topics that were dropped
     */
    static long prune(Jedis jedis, String key, long ttlMs) {
        if (ttlMs <= 0) {
            return 0L;
        }
        long min = System.currentTimeMillis() - ttlMs;
        try {
            return jedis.zremrangeByScore(key, "-inf", "(" + min);
        } catch (JedisDataException e) {
            if (!isWrongType(e)) {
                throw e;
            }
            convert(jedis, key, System.currentTimeMillis());
            return 0L;
        }
    }

    /**
     * Convert a registry of an older installation (a plain set) into the sorted set.
     *
     * @param jedis the connection
     * @param key   the key of the registry
     * @param now   the time the topics get as their score
     */
    private static void convert(Jedis jedis, String key, double now) {
        Set<String> members = jedis.smembers(key);
        jedis.del(key);
        if (!members.isEmpty()) {
            Map<String, Double> scores = new LinkedHashMap<>();
            for (String member : members) {
                scores.put(member, now);
            }
            jedis.zadd(key, scores);
        }
    }

    /**
     * @param e the exception of the client
     * @return whether the key holds another type than the one of the command
     */
    private static boolean isWrongType(Exception e) {
        return String.valueOf(e.getMessage()).contains("WRONGTYPE");
    }
}
