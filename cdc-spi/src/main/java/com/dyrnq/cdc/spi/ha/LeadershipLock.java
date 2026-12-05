package com.dyrnq.cdc.spi.ha;

/**
 * The lock of the leader election, described the way the storage of the offset can check it.
 *
 * <p><b>Why the storage of the offset needs to know the lock</b>: the fencing token of a term may
 * only be taken by the process that holds the leadership. A process that has lost the leadership
 * must not push the token above the one of the leader that replaced it, or that leader would be
 * fenced out by a process that does not lead any more: the capture of the real leader stops, and
 * the offset of the stream is written by a process that has no right to write it.
 *
 * <p>The check of the lock and the bump of the token have to be <b>one operation</b>, otherwise the
 * leadership can be lost between them. That is only possible when the election and the storage live
 * in the same backend: the storage then knows the lock of the election and can check it in the same
 * statement, script or transaction that takes the token.
 *
 * <p>The four fields are read as follows:
 * <ul>
 *     <li><b>redis</b>: the key holds the token of the owner; the lock is held when the key still
 *         holds that token;</li>
 *     <li><b>zookeeper</b>: the key is the path of the candidate node of this process; the lock is
 *         held when that node is still there (it is ephemeral: it disappears with the session);</li>
 *     <li><b>jdbc</b>: the key is the name of the advisory lock and the owner is the id of the
 *         session that took it; the lock is held when the database still gives that id for the
 *         name.</li>
 * </ul>
 */
public final class LeadershipLock {

    private final String backend;

    private final String instance;

    private final String key;

    private final String owner;

    /**
     * @param backend   the backend of the lock ({@code redis} / {@code zookeeper} / {@code jdbc})
     * @param instance  the identity of the place where the lock lives
     * @param key       the name of the lock in its backend
     * @param owner     the identity of the holder of the lock
     */
    public LeadershipLock(String backend, String instance, String key, String owner) {
        this.backend = backend == null ? "" : backend;
        this.instance = instance == null ? "" : instance;
        this.key = key == null ? "" : key;
        this.owner = owner == null ? "" : owner;
    }

    /**
     * A lock that cannot be checked: the token is taken without any check.
     *
     * @return the lock that says nothing
     */
    public static LeadershipLock none() {
        return new LeadershipLock("", "", "", "");
    }

    /**
     * @return the backend of the lock ({@code redis} / {@code zookeeper} / {@code jdbc})
     */
    public String backend() {
        return backend;
    }

    /**
     * The identity of the place where the lock lives: the address of the backend and the namespace
     * of its keys.
     *
     * <p>The storage of the offset only checks a lock that lives where it lives itself: a lock of
     * another Redis, of another ensemble or of another database cannot be checked from here, and
     * the token is then taken without the check.
     *
     * @return the identity of the place where the lock lives
     */
    public String instance() {
        return instance;
    }

    /**
     * @return the name of the lock in its backend (the key of Redis, the path of the znode, the
     *         name of the advisory lock)
     */
    public String key() {
        return key;
    }

    /**
     * @return the identity of the holder of the lock, as the lock records it (the token of the key
     *         of Redis, the path of the candidate node of ZooKeeper, the id of the session of the
     *         database)
     */
    public String owner() {
        return owner;
    }

    /**
     * @return whether the lock says anything at all
     */
    public boolean present() {
        return !backend.isEmpty() && !instance.isEmpty() && !key.isEmpty();
    }

    @Override
    public String toString() {
        if (!present()) {
            return "no lock";
        }
        return backend + " " + key + " of " + instance + " (held by " + owner + ")";
    }
}
