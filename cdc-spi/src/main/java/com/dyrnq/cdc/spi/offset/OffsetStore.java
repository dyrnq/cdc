package com.dyrnq.cdc.spi.offset;

import java.io.Closeable;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.ha.LeadershipLock;

/**
 * Storage of the consumed offset (the "breakpoint").
 *
 * <p>This is one of the two extension points of the CDC; the implementations are discovered with
 * the Java SPI (see {@link OffsetStoreProvider}), so a storage for ZooKeeper, etcd or Redis can be
 * added by dropping a jar into the classpath — no change of the capture itself is needed.
 *
 * <p>Two implementations ship with the CDC:
 * <ul>
 *     <li>{@code file} — a local file, for the single instance deployment;</li>
 *     <li>{@code jdbc} — a row in a table of a JDBC database (the source MySQL by default), shared
 *         by all the replicas of the same job; this is what makes the failover work.</li>
 * </ul>
 *
 * <p>The offset is written <b>after</b> the batch has been delivered to the MQ (see the publisher of
 * the capture), so a restart replays at most the last batch.
 */
public interface OffsetStore extends Closeable {

    /**
     * Reads the offset.
     *
     * <p>An empty storage and a broken one are not the same: an empty storage is the first start
     * of a capture (no offset has been written yet), a broken one is a failure that an operator
     * has to look at. The storage therefore throws {@link OffsetStoreCorruptedException} when it
     * holds a record that cannot be used, instead of answering "there is no offset": the capture
     * would start at the current position of the source and skip every increment that was written
     * in the meantime.
     *
     * @return the offset, or {@code null} when the storage holds none yet
     * @throws OffsetStoreCorruptedException when the storage holds a record that cannot be used
     */
    BinlogOffset load();

    /**
     * Saves the offset.
     *
     * @param offset the offset; {@code null} means "ignore"
     * @throws OffsetFencedException when the write was rejected because another replica has taken
     *         over the leadership
     */
    void save(BinlogOffset offset);

    /**
     * Starts a new leadership term.
     *
     * <p>A shared implementation bumps a fencing token in the storage: an offset written by a
     * leader that has been replaced is then rejected instead of overwriting the offset of the new
     * leader. A storage that is not shared (a local file) returns 0 and ignores the term.
     *
     * @return the fencing token of the new term
     */
    long beginTerm();

    /**
     * Starts a new leadership term, but only while the lock of the election is still held.
     *
     * <p>The token of a term may only be taken by the leader: a process that has lost the
     * leadership must not push the token above the one of the leader that replaced it, or that
     * leader would be fenced out by a process that does not lead any more (see
     * {@link com.dyrnq.cdc.spi.ha.LeadershipLock}).
     *
     * <p>A storage that cannot check the lock (a local file, or a lock that lives in another
     * backend) takes the term as {@link #beginTerm()} does.
     *
     * @param lock the lock of the election; {@code null} means "no lock to check"
     * @return the fencing token of the new term
     * @throws OffsetFencedException when the lock is not held anymore: the term is not taken
     */
    default long beginTerm(LeadershipLock lock) {
        return beginTerm();
    }

    /**
     * @return the type of the storage ({@code file} / {@code jdbc} / ...)
     */
    String type();

    /**
     * The fencing token of the current leadership term.
     *
     * @return the token, or 0 when the storage does not use one
     */
    default long epoch() {
        return 0L;
    }

    /**
     * The fencing token of the term that is <b>stored</b> right now.
     *
     * <p>It is the token of the storage and not the token of this process: a standby reads it and
     * sees the term of the leader it waits for. A token of 0 means that the storage holds no term
     * yet (or that the storage does not use one, like the local file).
     *
     * <p>It is read from the storage, so it may fail: a storage that cannot be reached throws.
     *
     * @return the token of the current term of the storage
     */
    default long currentEpoch() {
        return 0L;
    }

    /**
     * Whether the storage is shared by all the replicas of the same job.
     *
     * <p>The HA mode requires a shared storage: a standby that takes over has to see the offset of
     * the leader it replaces. A local file would leave it with a stale (or missing) position: it
     * would either replay a part of the stream or skip a part of it.
     *
     * @return {@code true} when every replica of the same job sees the same offset
     */
    default boolean shared() {
        return false;
    }

    @Override
    default void close() {}
}
