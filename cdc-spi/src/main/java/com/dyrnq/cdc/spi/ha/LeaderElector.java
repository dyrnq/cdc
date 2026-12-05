package com.dyrnq.cdc.spi.ha;

import java.io.Closeable;

/**
 * Election of the leader among the replicas of the same capture job.
 *
 * <p>This is the second extension point of the CDC; the implementations are discovered with the
 * Java SPI (see {@link LeaderElectorProvider}), so an election based on ZooKeeper, etcd or Redis
 * can be added by dropping a jar into the classpath — no change of the capture itself is needed.
 *
 * <p>The one that ships with the CDC is {@code jdbc}: it uses the advisory lock of a JDBC
 * database (the named lock of MySQL, the advisory lock of PostgreSQL, ...), which needs no extra
 * infrastructure.
 *
 * <p><b>Contract</b>:
 * <ul>
 *     <li>{@link #tryAcquire()} succeeds only when this process becomes <b>the</b> leader — at most
 *         one process at a time may succeed;</li>
 *     <li>{@link #verify()} succeeds as long as this process is still the leader. A leader that has
 *         lost the leadership (the lock was taken over, the connection died) has to stop capturing;</li>
 *     <li>{@link #release()} gives the leadership back, so that a standby takes over at once.</li>
 * </ul>
 *
 * <p>The implementation must be safe against a crashed leader: the leadership has to be released
 * automatically (a lease), not by an explicit call.
 */
public interface LeaderElector extends Closeable {

    /**
     * Tries to take the leadership, without waiting.
     *
     * @return {@code true} when this process is the leader now
     */
    boolean tryAcquire();

    /**
     * Checks that this process still holds the leadership.
     *
     * @return {@code true} when this process is still the leader
     */
    boolean verify();

    /**
     * @return whether this process currently holds the leadership
     */
    boolean isLeader();

    /**
     * Gives the leadership back (a standby can take over immediately).
     */
    void release();

    /**
     * @return the type of the election ({@code jdbc} / ...)
     */
    String type();

    /**
     * Registers the listener that is told when the state of the election changes.
     *
     * <p>The backends that can watch their election (the one of zookeeper watches the nodes of the
     * election) notify the listener as soon as something changes, so that the capture does not
     * have to wait for its next poll to notice that the leadership was taken or given back. The
     * other backends cannot tell a change, so the capture polls them.
     *
     * <p>The notification is only a hint: the capture reads the real state of the election when it
     * wakes up, so a notification that is repeated, out of order or lost does not change the role
     * of the process. The poll stays the safety net.
     *
     * <p>The default registers nothing and tells that the backend cannot notify: the capture then
     * polls, as it did before.
     *
     * @param listener the listener
     * @return whether the backend tells the changes of the election
     */
    default boolean addListener(LeaderElectorListener listener) {
        return false;
    }

    /**
     * Registers the listener that is told when the state of the connection to the backend changes.
     *
     * <p>The connection to the backend is not the same thing as the leadership: the backends whose
     * lock is released by the failure of the connection itself (the named lock of a JDBC database,
     * the lease of a key of redis) lose the leadership with it, and the capture sees it at its next
     * check. The backend of zookeeper is different: its lock is an ephemeral node, and that node
     * stays as long as the session of the client stays alive, so a broken connection does not cost
     * the leadership right away. Such a backend tells the state of its connection, so that the
     * capture knows the difference between a temporary failure (the leadership may still be held)
     * and the end of the session (the leadership is gone for good).
     *
     * <p>The notification is only a hint: the capture reads the real state of the election when it
     * wakes up. It decides nothing on its own.
     *
     * <p>The default registers nothing and tells that the backend cannot notify: the capture then
     * polls, as it did before.
     *
     * @param listener the listener
     * @return whether the backend tells the state of its connection
     */
    default boolean addConnectionListener(ElectionConnectionListener listener) {
        return false;
    }

    /**
     * The state of the connection to the backend of this election.
     *
     * @return the state of the connection; {@link ElectionConnectionState#UNKNOWN} when the backend
     *         does not tell it
     */
    default ElectionConnectionState connectionState() {
        return ElectionConnectionState.UNKNOWN;
    }

    /**
     * The lease of the leadership: how long the leadership of this backend survives without a
     * renewal.
     *
     * <p>Every backend that has a lease says how long it is, so that the capture can check that the
     * lease is renewed in time: a lease that is not longer than the interval of the check expires
     * before it is renewed, and the leadership is lost over and over again.
     *
     * <p>The renewal is made by {@link #verify()}: the implementations that have a lease renew it
     * there (the key of redis, the session of the database, the node of zookeeper).
     *
     * @return the lease of the leadership in milliseconds; {@code 0} when the backend has no lease
     *         (or does not tell)
     */
    default long leaseMs() {
        return 0;
    }

    /**
     * The lock of this election, described the way the storage of the offset can check it.
     *
     * <p>The storage of the offset uses it to take the fencing token of a term only while this
     * process holds the leadership: a process that has lost it must not push the token above the
     * one of the leader that replaced it (see {@link LeadershipLock}).
     *
     * @return the lock of this election; {@link LeadershipLock#none()} when the backend of the
     *         election cannot be checked by the storage of the offset
     */
    default LeadershipLock lock() {
        return LeadershipLock.none();
    }

    @Override
    default void close() {}
}
