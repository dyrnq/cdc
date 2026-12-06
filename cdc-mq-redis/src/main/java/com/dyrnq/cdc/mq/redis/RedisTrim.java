package com.dyrnq.cdc.mq.redis;

import java.util.List;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamGroupInfo;
import redis.clients.jedis.resps.StreamPendingSummary;

/**
 * The bound of the trimming of a Redis Stream.
 *
 * <p>The trimming of Redis does not know the consumer groups: {@code XTRIM} only takes a bound of
 * ids, and the entries that were delivered but not acknowledged are in the stream like the
 * others. A trimming that ignores them drops the messages of a sink that is catching up, and
 * they are gone: the consumer reads an entry whose content is not there any more.
 *
 * <p>The bound is therefore the id of the oldest entry that a consumer group has not consumed
 * yet: the entries before it are consumed by every group, so they can be dropped, and the
 * entries that are still to be read are kept. The bound never goes backwards — an entry that has
 * been consumed is never delivered again — so a bound that is computed now stays valid.
 *
 * <p>A stream that has no consumer group is a stream that nobody has read: every one of its
 * entries is still to be read, so none of them may be dropped. Such a bound is not "everything
 * has been consumed" but "nothing may be dropped" ({@link Bound#keep()}), and a stream that does
 * not exist is kept as well: there is nothing to trim.
 */
final class RedisTrim {

    private RedisTrim() {}

    /**
     * The bound of the trimming: what the trimming may drop.
     */
    static final class Bound {

        private enum Kind {
            /** nothing may be dropped */
            KEEP,
            /** every entry may be dropped */
            ALL,
            /** the entries before an id may be dropped */
            BEFORE
        }

        private static final Bound KEEP = new Bound(Kind.KEEP, null);

        private static final Bound ALL = new Bound(Kind.ALL, null);

        private final Kind kind;

        private final StreamEntryID id;

        private Bound(Kind kind, StreamEntryID id) {
            this.kind = kind;
            this.id = id;
        }

        /**
         * @return the bound of a stream that nothing may be dropped from
         */
        static Bound keep() {
            return KEEP;
        }

        /**
         * @return the bound of a stream that every consumer group has consumed
         */
        static Bound all() {
            return ALL;
        }

        /**
         * @param id the oldest entry that a consumer group has not consumed yet
         * @return the bound of a stream whose entries before the id may be dropped
         */
        static Bound before(StreamEntryID id) {
            return new Bound(Kind.BEFORE, id);
        }

        /**
         * @return whether no entry may be dropped
         */
        boolean keepsEverything() {
            return kind == Kind.KEEP;
        }

        /**
         * @return whether every entry may be dropped
         */
        boolean dropsEverything() {
            return kind == Kind.ALL;
        }

        /**
         * @return the oldest entry that a consumer group has not consumed yet, {@code null} when
         *         the bound does not name one
         */
        StreamEntryID id() {
            return id;
        }
    }

    /**
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @return what the trimming of the stream may drop: nothing when the stream does not exist
     *         or when no consumer group has read it, everything when every group has consumed
     *         everything that is in the stream, the entries before the oldest one that a group
     *         has not consumed yet otherwise
     */
    static Bound bound(Jedis jedis, String streamKey) {
        List<StreamGroupInfo> groups;
        try {
            groups = jedis.xinfoGroups(streamKey);
        } catch (JedisDataException e) {
            // the stream does not exist (any more): there is nothing to trim
            return Bound.keep();
        }
        if (groups.isEmpty()) {
            // the stream exists but no consumer group has read it: every entry of it is still to
            // be read, so none of them may be dropped
            return Bound.keep();
        }
        StreamEntryID bound = null;
        for (StreamGroupInfo group : groups) {
            bound = min(bound, candidate(jedis, streamKey, group));
        }
        if (bound == null) {
            // every group has consumed everything that is in the stream
            return Bound.all();
        }
        return Bound.before(bound);
    }

    /**
     * The oldest entry of a group that it has not consumed yet.
     *
     * <p>Two kinds of entries are not consumed by a group: the ones that were delivered to it but
     * not acknowledged (the oldest of them is the bound), and the ones that were never delivered
     * to it (they come after the last id the group received, so they are newer than the pending
     * ones).
     *
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @param group     the group
     * @return the id of the oldest entry the group has not consumed yet, {@code null} when it has
     *         consumed everything that is in the stream
     */
    private static StreamEntryID candidate(Jedis jedis, String streamKey, StreamGroupInfo group) {
        // the entries that were delivered but not acknowledged
        StreamPendingSummary pending = jedis.xpending(streamKey, group.getName());
        if (pending != null && pending.getTotal() > 0 && pending.getMinId() != null) {
            return pending.getMinId();
        }
        // the entries that were never delivered: the first one after the last id of the group
        StreamEntryID last = group.getLastDeliveredId();
        if (last == null) {
            // the group has read nothing: the oldest entry of the stream is still to be read
            return first(jedis, streamKey);
        }
        List<StreamEntry> entries = jedis.xrange(streamKey, "(" + id(last), "+", 1);
        if (entries == null || entries.isEmpty()) {
            // the group has read everything that is in the stream
            return null;
        }
        return entries.get(0).getID();
    }

    /**
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @return the id of the oldest entry of the stream, {@code null} when the stream is empty
     */
    private static StreamEntryID first(Jedis jedis, String streamKey) {
        List<StreamEntry> entries = jedis.xrange(streamKey, "-", "+", 1);
        if (entries == null || entries.isEmpty()) {
            return null;
        }
        return entries.get(0).getID();
    }

    /**
     * @param a the first id
     * @param b the second id
     * @return the older of the two ids, {@code null} when one of them is {@code null}
     */
    static StreamEntryID min(StreamEntryID a, StreamEntryID b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        // the ids are compared by their numbers, not by their text: "9-0" is older than "10-0"
        return a.compareTo(b) <= 0 ? a : b;
    }

    /**
     * @param id the id of an entry
     * @return the id in the form of Redis ("1700000000000-0")
     */
    static String id(StreamEntryID id) {
        return id.getTime() + "-" + id.getSequence();
    }
}
