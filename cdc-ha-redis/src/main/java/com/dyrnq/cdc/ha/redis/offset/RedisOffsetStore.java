package com.dyrnq.cdc.ha.redis.offset;

import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.ha.redis.RedisKeys;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Shared offset storage in Redis.
 *
 * <p>The offset of a source lives in one hash:
 *
 * <pre>{@code
 * HSET cdc:offset:10.0.0.9:3306 epoch 3 file mysql-bin.000004 position 25969 gtid "" eventTs 1730000000000
 * }</pre>
 *
 * <p><b>Why it has to be shared</b>: when a replica takes over the stream, it has to continue
 * exactly where the previous leader stopped. A local file would leave the standby with its own
 * (stale or missing) offset: it would either replay a part of the stream or skip a part of it.
 *
 * <p><b>Fencing</b>: every leadership term gets its own {@code epoch}, which is bumped when the
 * term starts. A write is only accepted when the epoch of the writer is still the current one. A
 * leader that has been replaced can no longer overwrite the offset of the new leader - the write
 * is rejected with an {@link OffsetFencedException}.
 *
 * <p><b>The token lives in a key of its own</b>: the epoch is not the epoch field of the hash, it
 * is the number that the key {@code cdc:term:<sourceId>} holds. The token has to outlive the
 * backup and the restore of the offset: an operator who restores the hash from a backup would
 * restore the epoch of the hash as well, and the leader that was fenced out would write again
 * (the hash would match its epoch) while the real leader would be fenced out in return. With the
 * token in a key of its own, the restore of the hash does not move the token: the fenced out
 * leader stays fenced out.
 *
 * <p>The key of the token is also what tells <b>a reset</b> and <b>a first start</b> apart: the
 * key of the token is there and the hash of the offset is not, then the storage has been emptied
 * (or restored) behind the back of the capture. The capture does not know where it is any more, so
 * it does not write an offset and says what has to be repaired (see
 * {@link OffsetStoreResetException}).
 *
 * <p><b>The compare-and-set</b>: the check of the epoch and the write of the offset have to happen
 * in one step, otherwise two leaders could both pass the check and both write. Redis runs a Lua
 * script atomically, so the check and the write are one command:
 *
 * <pre>{@code
 * local epoch = redis.call('GET', KEYS[2])
 * if not epoch then return -3 end
 * if tonumber(epoch) ~= tonumber(ARGV[1]) then return -1 end
 * if redis.call('EXISTS', KEYS[1]) == 0 then return -2 end
 * redis.call('HSET', KEYS[1], 'file', ARGV[2], 'position', ARGV[3], 'gtid', ARGV[4], 'eventTs', ARGV[5])
 * return 1
 * }</pre>
 *
 * <p>It is the counterpart of the {@code UPDATE ... WHERE epoch = ?} of the MySQL storage and of
 * the version check of the znode of the ZooKeeper storage.
 *
 * <p>Because the epoch is only bumped by an atomic increment, it grows monotonically and two
 * candidates that try to take over at the same time cannot both win: the loser writes an offset
 * with a stale epoch and is fenced on its first write.
 *
 * <p><b>A record that cannot be used is not an empty hash</b>: a hash that holds nothing (or only
 * the epoch of the term) means "no offset yet". A hash that holds a record that cannot be used (a
 * position that is not a number, a file without a position) is a broken offset: the storage
 * throws {@link OffsetStoreCorruptedException} and the capture fails fast. Answering "there is no
 * offset" would make the capture start at the current position of the source and skip the
 * increments of the window.
 */
public class RedisOffsetStore implements OffsetStore {

    private static final Logger LOG = Logger.getLogger(RedisOffsetStore.class.getName());

    /**
     * The field that holds the term that wrote this offset.
     */
    public static final String FIELD_EPOCH = "epoch";

    /**
     * The field that holds the name of the binlog file.
     */
    public static final String FIELD_FILE = "file";

    /**
     * The field that holds the position in the binlog file.
     */
    public static final String FIELD_POSITION = "position";

    /**
     * The field that holds the GTID set.
     */
    public static final String FIELD_GTID = "gtid";

    /**
     * The field that holds the timestamp of the event.
     */
    public static final String FIELD_EVENT_TS = "eventTs";

    /**
     * The script that writes the offset, but only when the token of the leadership is still the
     * one of the writer.
     *
     * <p>It returns {@code 1} when the offset was written, {@code -1} when the token does not
     * match (the writer has been fenced), {@code -2} when the record of the offset is gone (the
     * storage has been reset) and {@code -3} when the record of the token is gone (the storage has
     * been reset as well).
     */
    private static final String SAVE_SCRIPT = "local epoch = redis.call('GET', KEYS[2]) "
            + "if not epoch then return -3 end "
            + "if tonumber(epoch) ~= tonumber(ARGV[1]) then return -1 end "
            + "if redis.call('EXISTS', KEYS[1]) == 0 then return -2 end "
            + "redis.call('HSET', KEYS[1], 'file', ARGV[2], 'position', ARGV[3], "
            + "'gtid', ARGV[4], 'eventTs', ARGV[5], 'epoch', ARGV[1]) "
            + "return 1";

    /**
     * The script that starts a term: it bumps the token and keeps the record of the offset.
     *
     * <p>It returns the new epoch, or {@code -2} when the record of the token is there and the
     * record of the offset is not: the storage has been reset (emptied, or restored from a backup)
     * behind the back of the capture.
     *
     * <p>The token starts from the epoch of the offset (the first argument), so that it does not go
     * back when a deployment that ran the previous version is upgraded.
     */
    private static final String BEGIN_TERM_SCRIPT = "local epoch = redis.call('GET', KEYS[1]) "
            + "if epoch and redis.call('EXISTS', KEYS[2]) == 0 then return -2 end "
            + "if redis.call('EXISTS', KEYS[2]) == 0 then redis.call('HSET', KEYS[2], 'epoch', ARGV[1]) end "
            + "if not epoch then redis.call('SET', KEYS[1], ARGV[1]) end "
            + "local next = redis.call('INCR', KEYS[1]) "
            + "redis.call('HSET', KEYS[2], 'epoch', next) "
            + "return next";

    /**
     * The script that starts a term while the lock of the election is held.
     *
     * <p>It is the script above with the check of the lock in front of it: the key of the lock has
     * to hold the token of this process. A process that has lost the leadership does not bump the
     * token of the term, so it cannot push the token above the one of the leader that replaced it
     * (that leader would be fenced out by a process that does not lead any more).
     *
     * <p>It returns {@code -1} when the lock is not held anymore.
     */
    private static final String BEGIN_TERM_LOCKED_SCRIPT =
            "if redis.call('GET', KEYS[3]) ~= ARGV[2] then return -1 end " + BEGIN_TERM_SCRIPT;

    private final JedisPool pool;

    private final String key;

    private final String termKey;

    private final String sourceId;

    /**
     * The identity of the place where the keys live: the address of the Redis and the namespace of
     * its keys. The lock of the election is only checked when it lives there as well.
     */
    private final String instance;

    private volatile long epoch;

    /**
     * Whether the warning about a lock that cannot be checked has already been written.
     */
    private volatile boolean warned;

    /**
     * @param pool     the connection pool
     * @param key      the key of the hash that holds the offset
     * @param sourceId the identity of the stream
     */
    public RedisOffsetStore(JedisPool pool, String key, String sourceId) {
        this(pool, key, termKeyOf(key, sourceId), sourceId, "");
    }

    /**
     * Derives the key of the token from the key of the offset: the two keys belong together, they
     * live in the same namespace (the prefix of the deployment) and only the name of the key
     * changes.
     *
     * @param offsetKey the key of the hash that holds the offset
     * @param sourceId  the identity of the stream
     * @return the key of the token
     */
    private static String termKeyOf(String offsetKey, String sourceId) {
        String suffix = RedisKeys.segment(sourceId);
        String offsetSuffix = RedisKeys.OFFSET_PREFIX + suffix;
        if (offsetKey != null && offsetKey.endsWith(offsetSuffix)) {
            return offsetKey.substring(0, offsetKey.length() - offsetSuffix.length()) + RedisKeys.TERM_PREFIX + suffix;
        }
        return RedisKeys.termKey(sourceId);
    }

    /**
     * @param pool     the connection pool
     * @param key      the key of the hash that holds the offset
     * @param termKey  the key that holds the token of the leadership
     * @param sourceId the identity of the stream
     */
    public RedisOffsetStore(JedisPool pool, String key, String termKey, String sourceId) {
        this(pool, key, termKey, sourceId, "");
    }

    /**
     * @param pool     the connection pool
     * @param key      the key of the hash that holds the offset
     * @param termKey  the key that holds the token of the leadership
     * @param sourceId the identity of the stream
     * @param instance the identity of the place where the keys live
     */
    public RedisOffsetStore(JedisPool pool, String key, String termKey, String sourceId, String instance) {
        this.pool = pool;
        this.key = key;
        this.termKey = termKey;
        this.sourceId = sourceId;
        this.instance = instance;
    }

    /**
     * Reads the offset of this source.
     *
     * <p>A hash that holds nothing (or only the epoch of the term) is the first start of this
     * source: there is no offset yet. A hash that holds a record that <b>cannot be used</b> is
     * not the same: the capture has to know that the offset was lost (it fails fast), instead of
     * starting at the current position of the source and skipping the increments of the window.
     *
     * @return the offset, or {@code null} when there is none yet
     * @throws IllegalStateException when the storage cannot be read: a failed read must not be
     *         mistaken for "there is no offset", otherwise the capture would restart from the
     *         current position of the server and silently skip the increment in between
     * @throws OffsetStoreCorruptedException when the hash holds a record that cannot be used
     */
    @Override
    public BinlogOffset load() {
        Map<String, String> stored;
        try (Jedis jedis = pool.getResource()) {
            stored = jedis.hgetAll(key);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read the offset from " + key + ": " + e.getMessage(), e);
        }
        if (stored == null || stored.isEmpty()) {
            // nothing was written yet
            return null;
        }
        String file = stored.get(FIELD_FILE);
        String positionText = stored.get(FIELD_POSITION);
        if (file == null && positionText == null) {
            // only the epoch of the term: the offset has not been written yet
            return null;
        }
        if (file == null || file.isBlank()) {
            throw new OffsetStoreCorruptedException("the offset of " + sourceId + " in " + key
                    + " cannot be used: the record does not hold a binlog file");
        }
        long position = parsePosition(positionText);
        if (position <= 0) {
            throw new OffsetStoreCorruptedException("the offset of " + sourceId + " in " + key
                    + " cannot be used: the position of the file " + file + " is " + position);
        }
        BinlogOffset offset = new BinlogOffset(file, position);
        offset.setGtid(stored.getOrDefault(FIELD_GTID, ""));
        offset.setEventTs(parseEventTs(stored.get(FIELD_EVENT_TS)));
        return offset;
    }

    /**
     * Saves the offset, fenced by the token of the current leadership term.
     *
     * <p>The write is refused when the token of the storage is not the one of this process: the
     * leader that has been replaced cannot overwrite the offset of the new leader.
     *
     * @param offset the offset; {@code null} means "ignore"
     * @throws OffsetFencedException     when another leader has taken over in the meantime
     * @throws OffsetStoreResetException when the storage has been reset (the record of the offset
     *                                   is gone and the token is still there)
     */
    @Override
    public void save(BinlogOffset offset) {
        if (offset == null || !offset.isValid()) {
            return;
        }
        if (epoch <= 0) {
            throw new IllegalStateException("beginTerm() must be called before the offset is saved");
        }
        long result;
        try (Jedis jedis = pool.getResource()) {
            result = (Long) jedis.eval(
                    SAVE_SCRIPT,
                    List.of(key, termKey),
                    List.of(
                            String.valueOf(epoch),
                            offset.getFile(),
                            String.valueOf(offset.getPosition()),
                            offset.getGtid() == null ? "" : offset.getGtid(),
                            String.valueOf(offset.getEventTs())));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to save the offset into " + key + ": " + e.getMessage(), e);
        }
        if (result == 1L) {
            return;
        }
        if (result == -2L || result == -3L) {
            // The record of the offset is gone (or the record of the token is gone): the storage
            // has been reset. The offset is not written: the capture does not know where it is.
            throw resetException();
        }
        throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                + " has been taken over (epoch " + epoch + " is not the current one)");
    }

    /**
     * Starts a new leadership term: bumps the fencing token and keeps it locally.
     *
     * <p>The offset itself is kept: only the token is bumped. The new leader has to resume from
     * the position of the previous one, so clearing the offset here would make it start from the
     * current position of the server and skip the increment in between.
     *
     * @return the new epoch
     * @throws OffsetStoreResetException when the storage has been reset: the record of the token is
     *                                    there and the record of the offset is not
     */
    @Override
    public long beginTerm() {
        return startTerm(null);
    }

    /**
     * Starts a new leadership term, but only while the lock of the election is held.
     *
     * <p>The check of the lock and the bump of the token are one script: a process that has lost
     * the leadership does not bump the token, so it cannot push the token above the one of the
     * leader that replaced it.
     *
     * @param lock the lock of the election
     * @return the new epoch
     * @throws OffsetFencedException     when the lock is not held anymore: the term is not taken
     * @throws OffsetStoreResetException when the storage has been reset: the record of the token is
     *                                    there and the record of the offset is not
     */
    @Override
    public long beginTerm(LeadershipLock lock) {
        if (!checkable(lock)) {
            return startTerm(null);
        }
        return startTerm(lock);
    }

    /**
     * Whether the lock of the election can be checked from here: it has to live in this Redis and
     * in the same namespace of keys.
     *
     * @param lock the lock of the election
     * @return whether the lock can be checked
     */
    private boolean checkable(LeadershipLock lock) {
        if (lock == null || !lock.present()) {
            return false;
        }
        if (!"redis".equals(lock.backend()) || !lock.instance().equals(instance)) {
            if (!warned) {
                warned = true;
                LOG.warning("The lock of the election (" + lock + ") does not live in the Redis of the offset ("
                        + instance + "): the fencing token of a term is not bound to the lock of the election");
            }
            return false;
        }
        return true;
    }

    /**
     * Starts a term.
     *
     * @param lock the lock of the election, or {@code null} when the term is not bound to a lock
     * @return the new epoch
     */
    private long startTerm(LeadershipLock lock) {
        long result;
        try (Jedis jedis = pool.getResource()) {
            if (lock == null) {
                result = (Long)
                        jedis.eval(BEGIN_TERM_SCRIPT, List.of(termKey, key), List.of(String.valueOf(storedEpoch())));
            } else {
                result = (Long) jedis.eval(
                        BEGIN_TERM_LOCKED_SCRIPT,
                        List.of(termKey, key, lock.key()),
                        List.of(String.valueOf(storedEpoch()), lock.owner()));
            }
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to start a new leadership term on " + termKey + ": " + e.getMessage(), e);
        }
        if (result == -1L) {
            // The lock is not held anymore: the term is not taken. The token of the storage stays
            // where it is, so the leader that replaced this process keeps its token.
            throw new OffsetFencedException("The leadership of " + sourceId + " is not held anymore (the lock "
                    + lock.key() + " does not hold the token of this process): the term is not taken, so that the"
                    + " leader that replaced this process is not fenced out");
        }
        if (result == -2L) {
            throw resetException();
        }
        this.epoch = result;
        LOG.info("New leadership term: source=" + sourceId + " epoch=" + result + " key=" + key + " term=" + termKey);
        return result;
    }

    /**
     * The epoch that the record of the offset carries.
     *
     * <p>It is the value the token starts from when it is created: the token must not go back when
     * a deployment that ran the previous version (which kept the epoch in the hash) is upgraded.
     *
     * @return the epoch of the record of the offset (0 when there is none)
     */
    private long storedEpoch() {
        try (Jedis jedis = pool.getResource()) {
            String value = jedis.hget(key, FIELD_EPOCH);
            if (value == null || value.isBlank()) {
                return 0L;
            }
            try {
                return Long.parseLong(value.trim());
            } catch (NumberFormatException e) {
                return 0L;
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read the term of " + sourceId + ": " + e.getMessage(), e);
        }
    }

    /**
     * The reason why the storage cannot be used: the record of the offset is gone and the record
     * of the token is still there, so the storage has been emptied (or restored) behind the back
     * of the capture.
     *
     * @return the exception
     */
    private OffsetStoreResetException resetException() {
        return new OffsetStoreResetException("The offset of " + sourceId + " is gone from " + key
                + " while the term " + epoch + " is still the current one: the storage has been reset (it was"
                + " emptied, or it was restored from a backup). The offset is not written: the capture does not know"
                + " where it is. Restore the record of the offset, or empty the record of the term as well (the"
                + " capture then starts from the beginning, and the window that was lost is lost).");
    }

    /**
     * @return the fencing token of the current term (0 when no term has been started)
     */
    @Override
    public long epoch() {
        return epoch;
    }

    /**
     * The token of the term that is stored right now.
     *
     * <p>It is the token of the key of the term, not the token of this process: a standby reads it
     * and sees the term of the leader it waits for.
     *
     * @return the token of the stored term (0 when the storage holds no term)
     */
    @Override
    public long currentEpoch() {
        try (Jedis jedis = pool.getResource()) {
            String value = jedis.get(termKey);
            if (value == null || value.isBlank()) {
                return 0L;
            }
            try {
                return Long.parseLong(value.trim());
            } catch (NumberFormatException e) {
                return 0L;
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read the term of " + sourceId + ": " + e.getMessage(), e);
        }
    }

    /**
     * @return the identity of the stream this store belongs to
     */
    public String sourceId() {
        return sourceId;
    }

    /**
     * @return the key of the hash that holds the offset
     */
    public String offsetKey() {
        return key;
    }

    /**
     * @return the key that holds the token of the leadership
     */
    public String termKey() {
        return termKey;
    }

    @Override
    public String type() {
        return "redis";
    }

    /**
     * The offset lives in the Redis, so every replica of the same job sees the same offset.
     *
     * @return always {@code true}
     */
    @Override
    public boolean shared() {
        return true;
    }

    @Override
    public void close() {
        pool.close();
    }

    /**
     * The position of the offset.
     *
     * <p>A position that is not a number is not a position: folding it into {@code 0} would make
     * the storage answer "there is no offset" and the capture would start at the current position
     * of the source, skipping the increments of the window.
     *
     * @param value the value of the field
     * @return the position, 0 when the field is missing
     * @throws OffsetStoreCorruptedException when the field holds something that is not a number
     */
    private static long parsePosition(String value) {
        if (value == null || value.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new OffsetStoreCorruptedException(
                    "the offset record holds a position that is not a number: " + value, e);
        }
    }

    /**
     * The timestamp of the last event.
     *
     * <p>It does not decide where the capture goes on: a value that cannot be read is only a
     * warning, the offset itself is still usable.
     *
     * @param value the value of the field
     * @return the timestamp, 0 when the field is missing or cannot be read
     */
    private static long parseEventTs(String value) {
        if (value == null || value.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            LOG.log(Level.WARNING, "the offset record holds a timestamp that is not a number: " + value);
            return 0L;
        }
    }
}
