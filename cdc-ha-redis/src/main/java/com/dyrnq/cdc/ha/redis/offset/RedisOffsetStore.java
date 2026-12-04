package com.dyrnq.cdc.ha.redis.offset;

import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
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
 * <p><b>The compare-and-set</b>: the check of the epoch and the write of the offset have to happen
 * in one step, otherwise two leaders could both pass the check and both write. Redis runs a Lua
 * script atomically, so the check and the write are one command:
 *
 * <pre>{@code
 * if HGET key epoch ~= ARGV[1] then return -1 end
 * HSET key file ... position ... gtid ... eventTs ...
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
     * The field that holds the fencing token.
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
     * The script that writes the offset, but only when the epoch is still the current one.
     *
     * <p>It returns {@code 1} when the offset was written, {@code -1} when the epoch does not
     * match (the writer has been fenced) and {@code 0} when there is no epoch at all (the term
     * was not started).
     */
    private static final String SAVE_SCRIPT = "local epoch = redis.call('HGET', KEYS[1], 'epoch') "
            + "if not epoch then return 0 end "
            + "if tonumber(epoch) ~= tonumber(ARGV[1]) then return -1 end "
            + "redis.call('HSET', KEYS[1], 'file', ARGV[2], 'position', ARGV[3], "
            + "'gtid', ARGV[4], 'eventTs', ARGV[5]) "
            + "return 1";

    private final JedisPool pool;

    private final String key;

    private final String sourceId;

    private volatile long epoch;

    /**
     * @param pool     the connection pool
     * @param key      the key of the hash that holds the offset
     * @param sourceId the identity of the stream
     */
    public RedisOffsetStore(JedisPool pool, String key, String sourceId) {
        this.pool = pool;
        this.key = key;
        this.sourceId = sourceId;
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
     * Saves the offset, fenced by the epoch of the current leadership term.
     *
     * @param offset the offset; {@code null} means "ignore"
     * @throws OffsetFencedException when another leader has taken over in the meantime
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
                    List.of(key),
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
        if (result == 0L) {
            throw new IllegalStateException(
                    "The offset write was rejected: the term of " + sourceId + " was not started (beginTerm)");
        }
        throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                + " has been taken over (epoch " + epoch + " is not the current one)");
    }

    /**
     * Starts a new leadership term: bumps the fencing token and keeps it locally.
     *
     * <p>The offset itself is kept: only the epoch is bumped. The new leader has to resume from
     * the position of the previous one, so clearing the offset here would make it start from the
     * current position of the server and skip the increment in between.
     *
     * @return the new epoch
     */
    @Override
    public long beginTerm() {
        long next;
        try (Jedis jedis = pool.getResource()) {
            next = jedis.hincrBy(key, FIELD_EPOCH, 1L);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to start a new leadership term on " + key + ": " + e.getMessage(), e);
        }
        this.epoch = next;
        LOG.info("New leadership term: source=" + sourceId + " epoch=" + next + " key=" + key);
        return next;
    }

    /**
     * @return the fencing token of the current term (0 when no term has been started)
     */
    @Override
    public long epoch() {
        return epoch;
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
