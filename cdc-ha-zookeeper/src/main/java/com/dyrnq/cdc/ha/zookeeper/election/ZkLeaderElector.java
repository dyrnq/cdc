package com.dyrnq.cdc.ha.zookeeper.election;

import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import com.dyrnq.cdc.ha.zookeeper.ZkAclException;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.spi.ha.ElectionConnectionListener;
import com.dyrnq.cdc.spi.ha.ElectionConnectionState;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorListener;
import com.dyrnq.cdc.spi.ha.LeadershipLock;

/**
 * Leader election of the capture side, based on the ephemeral sequential nodes of ZooKeeper.
 *
 * <p>The recipe is the standard one of ZooKeeper: every candidate creates an ephemeral sequential
 * node under the root of the election, and <b>the candidate with the lowest sequence number is the
 * leader</b>. The sequence is assigned by the server in the order of the creation, so the candidates
 * are ordered by the time they joined.
 *
 * <pre>{@code
 * /cdc-capture:10.0.0.9:3306/c-0000000001     the leader
 * /cdc-capture:10.0.0.9:3306/c-0000000002     a standby
 * }</pre>
 *
 * <p>The flow:
 *
 * <ol>
 *     <li>a standby calls {@link #tryAcquire()} every few seconds — it succeeds only when it has
 *         the lowest sequence number;</li>
 *     <li>the leader calls {@link #verify()} periodically: it checks that its own node is still
 *         there and that no other candidate has a lower sequence number;</li>
 *     <li>on a shutdown {@link #release()} gives the leadership back, so a standby takes over.</li>
 * </ol>
 *
 * <p><b>The change of the candidates is watched</b>: ZooKeeper watches the nodes of the election,
 * and the election tells its listener when a candidate joins or leaves. The capture does not have to
 * wait for its next poll to notice that the leadership was given back, so a standby takes over at
 * once. The poll stays the safety net: the notification is only a hint, and the capture reads the
 * real state of the election when it wakes up.
 *
 * <p><b>The lease</b>: the node is ephemeral, so it disappears together with the session of the
 * client. A crashed leader therefore releases the leadership without any cleanup — but only when
 * its session expires, which is what the session timeout is for. The failover of an election in
 * ZooKeeper is consequently slower than the failover of the named lock of MySQL (the lock of MySQL
 * is released as soon as the connection breaks): the failover takes the session timeout plus the
 * retry interval of the standby.
 *
 * <p><b>A session that expired</b> means the node is gone. The next {@link #tryAcquire()} creates a
 * new one, which gets a higher sequence number: the process that lost its session does not take the
 * leadership back from the candidates that have been waiting — which is the correct behaviour,
 * because it has proven that it was not reachable for a while.
 *
 * <p><b>The state of the connection is told</b>: the client of Curator knows when the connection
 * to the ensemble breaks, when the session expires and when the connection is back. A broken
 * connection does not cost the leadership right away (the node of the candidate stays as long as
 * the session stays alive, and nobody else can take the leadership while it is there), but the
 * expiry of the session does: the leadership is lost at that moment, and the capture is told at
 * once instead of waiting for its next check.
 */
public class ZkLeaderElector implements LeaderElector {

    private static final Logger LOG = Logger.getLogger(ZkLeaderElector.class.getName());

    /**
     * The prefix of the candidate nodes. The sequence number that ZooKeeper appends to it is zero
     * padded, so the names can be compared as strings.
     */
    private static final String NODE_PREFIX = "c-";

    private final CuratorFramework client;

    private final String electionPath;

    private final String sourceId;

    /**
     * The identity of the place where the lock lives: the connection string of the ensemble. The
     * offset storage checks the lock only when it lives in the same ensemble.
     */
    private final String instance;

    /**
     * The ACL of the nodes of the election. It is checked right after the root is created: the
     * ensemble has to bind the nodes to the identity of the client, otherwise they are not
     * protected at all.
     */
    private final List<ACL> acl;

    /**
     * The lease of the leadership: the timeout of the session of the ensemble. The node of the
     * candidate is ephemeral, so it disappears with the session: that is what bounds the failover
     * of a frozen leader.
     */
    private final long leaseMs;

    /**
     * The full path of the candidate node of this process ({@code null} when there is none).
     */
    private volatile String myNode;

    private volatile boolean leader;

    /**
     * The listener that is told when the candidates of the election change ({@code null} when
     * nobody listens).
     */
    private volatile LeaderElectorListener listener;

    /**
     * Whether the election is closed: the watch of the candidates is not armed again then.
     */
    private volatile boolean closed = false;

    /**
     * The state of the connection to the ensemble.
     *
     * <p>It is the state that says whether the leadership can still be held: the node of the
     * candidate is ephemeral, so it stays as long as the session of the client stays alive, and a
     * broken connection does not end the session right away.
     */
    private volatile ElectionConnectionState connectionState = ElectionConnectionState.UNKNOWN;

    /**
     * The listener that is told when the state of the connection changes ({@code null} when nobody
     * listens).
     */
    private volatile ElectionConnectionListener connectionListener;

    /**
     * The listener of the client of Curator: it is the one that knows the state of the connection.
     */
    private final ConnectionStateListener curatorConnectionListener = (client, newState) -> connectionChanged(newState);

    /**
     * The watch of the candidates.
     *
     * <p>It is <b>one object</b> for the whole life of the elector, and every read of the
     * candidates registers it again. The client of ZooKeeper keeps the watchers of a path in a
     * set, and a set holds one copy of an object: the same watcher is registered once, so the set
     * stays of the size of one, and a change of the candidates is told once.
     *
     * <p>A watcher of its own for every read would fill the set: the set only grows, and a change
     * would be told to every watcher that was ever registered (and every notification starts a
     * thread that reads the candidates again, so the set would grow all the more).
     */
    private final Watcher candidatesWatcher = (Watcher) this::candidatesChanged;

    public ZkLeaderElector(CuratorFramework client, String electionPath, String sourceId, List<ACL> acl) {
        this(client, electionPath, sourceId, acl, "");
    }

    public ZkLeaderElector(
            CuratorFramework client, String electionPath, String sourceId, List<ACL> acl, String instance) {
        this(client, electionPath, sourceId, acl, instance, 0L);
    }

    /**
     * @param client        the client of the ensemble
     * @param electionPath  the path of the election
     * @param sourceId      the identity of the stream
     * @param acl           the ACL of the nodes
     * @param instance      the identity of the place where the lock lives
     * @param leaseMs       the lease of the leadership: the timeout of the session of the ensemble
     */
    public ZkLeaderElector(
            CuratorFramework client,
            String electionPath,
            String sourceId,
            List<ACL> acl,
            String instance,
            long leaseMs) {
        this.client = client;
        this.electionPath = electionPath;
        this.sourceId = sourceId;
        this.acl = acl == null || acl.isEmpty() ? ZooDefs.Ids.OPEN_ACL_UNSAFE : acl;
        this.instance = instance;
        this.leaseMs = leaseMs;
    }

    /**
     * Tries to take the leadership, without waiting.
     *
     * @return {@code true} when this process is the leader now
     */
    @Override
    public synchronized boolean tryAcquire() {
        try {
            ensureRoot();
            List<String> children = children();
            String node = ensureNode(children);
            if (!children.contains(name(node))) {
                // the node has just been created, so the list of the candidates is not complete yet
                children = children();
            }
            boolean acquired = isLowest(children, name(node));
            this.leader = acquired;
            if (acquired) {
                // The lock is taken: the capture takes over (it reads the offset of the storage
                // and it connects to the source). The leadership is acquired when the term of
                // the storage is taken, and the capture says so then.
                LOG.info("The lock of the election was taken: " + electionPath + " (the candidate " + name(node)
                        + "), the capture takes over");
            }
            return acquired;
        } catch (ZkAclException e) {
            // The ensemble does not enforce the ACL: this is a configuration error and not a
            // transient failure, so it is reported as such.
            LOG.log(Level.SEVERE, "Failed to acquire the leadership of " + electionPath + ": " + e.getMessage(), e);
            this.leader = false;
            return false;
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to acquire the leadership of " + electionPath + ": " + e.getMessage());
            this.leader = false;
            return false;
        }
    }

    /**
     * Checks that the leadership is still held by this process.
     *
     * <p>The leadership is lost when the session has expired (the node is gone) or when another
     * candidate has a lower sequence number.
     *
     * <p><b>A broken connection is not the loss of the leadership</b>: the node of the candidate is
     * ephemeral, so it stays as long as the session of the client stays alive, and the session is
     * only expired by the ensemble. A read that fails because the ensemble cannot be reached
     * therefore does not tell that the leadership is gone: the leadership is kept until the session
     * expires (the backend tells it then), because nobody else can take it over while the node is
     * there.
     *
     * @return {@code true} when this process still holds the leadership
     */
    @Override
    public synchronized boolean verify() {
        if (!this.leader) {
            return false;
        }
        try {
            List<String> children = children();
            String node = this.myNode;
            if (node == null || !children.contains(name(node))) {
                this.leader = false;
                LOG.warning("The leadership of " + electionPath + " is lost: the session has expired");
                return false;
            }
            boolean held = isLowest(children, name(node));
            if (!held) {
                this.leader = false;
                LOG.warning("The leadership of " + electionPath + " has been taken over by another candidate");
            }
            return held;
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // The root of the election is gone: the node of the candidate is gone with it, so the
            // leadership is lost for good.
            this.leader = false;
            this.myNode = null;
            LOG.warning("The root of the election " + electionPath + " is gone: the leadership is lost");
            return false;
        } catch (Exception e) {
            if (this.connectionState == ElectionConnectionState.LOST) {
                // The session is gone: the node of the candidate is gone with it, so the leadership
                // is lost for good.
                this.leader = false;
                this.myNode = null;
                LOG.warning("The session of the election " + electionPath + " is lost: the leadership is lost");
                return false;
            }
            if (!isTheEnsembleUnreachable(e)) {
                // The failure is not the connection: the state of the election is unknown, and the
                // leadership is not held on an unknown state.
                this.leader = false;
                LOG.log(Level.WARNING, "Failed to verify the leadership of " + electionPath + ": " + e.getMessage());
                return false;
            }
            // The ensemble cannot be reached right now, but the session can still be alive: the
            // node of the candidate is still there, and nobody else can take the leadership. The
            // leadership is kept until the session expires.
            LOG.log(
                    Level.WARNING,
                    "Failed to verify the leadership of " + electionPath + ": " + e.getMessage()
                            + " (the connection of the ensemble is " + this.connectionState
                            + ", the leadership is kept until the session expires)");
            return this.leader;
        }
    }

    /**
     * Whether the failure is the ensemble that cannot be reached.
     *
     * <p>Such a failure says nothing about the leadership: the node of the candidate is ephemeral,
     * and it stays as long as the session of the client stays alive. Any other failure says that
     * the state of the election is unknown, and the leadership is not held on an unknown state.
     *
     * @param e the failure
     * @return whether the ensemble could not be reached
     */
    static boolean isTheEnsembleUnreachable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof org.apache.zookeeper.KeeperException.ConnectionLossException
                    || t instanceof org.apache.zookeeper.KeeperException.OperationTimeoutException
                    || t instanceof java.io.IOException) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    /**
     * Gives the leadership back (a standby can take over at once).
     *
     * <p>The node of the candidate is deleted, so that the candidates that wait take the
     * leadership at once. When the delete fails, the node stays where it is: it has the lowest
     * sequence number, so it blocks the election, and the process keeps it and owns it. The
     * process finds its node again on the next read, and it can lead once more; the candidates
     * that wait are not blocked by a node that nobody owns.
     */
    @Override
    public synchronized void release() {
        String node = this.myNode;
        this.leader = false;
        if (node == null) {
            this.myNode = null;
            return;
        }
        try {
            client.delete().forPath(node);
            this.myNode = null;
            LOG.info("Released the leadership of " + electionPath);
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // already gone (the session has expired)
            this.myNode = null;
        } catch (Exception e) {
            // The node is still there: it blocks the election (it has the lowest sequence
            // number), so the process keeps it and owns it. The failure is told: a release that
            // does not happen is not a release.
            LOG.log(
                    Level.WARNING,
                    "Failed to release the leadership of " + electionPath + ": the candidate " + name(node)
                            + " is still there, the election waits for it to be gone",
                    e);
        }
    }

    /**
     * @return whether this process currently holds the leadership
     */
    @Override
    public boolean isLeader() {
        return this.leader;
    }

    /**
     * @return the type of the election
     */
    @Override
    public String type() {
        return "zookeeper";
    }

    /**
     * Registers the listener that is told when the candidates of the election change.
     *
     * <p>The candidates are the nodes of the election, and ZooKeeper watches them: the watch is
     * attached to the read of the candidates, so the capture is told as soon as a candidate joins
     * or leaves - the takeover of a leader that stopped gracefully does not wait for the next poll
     * then.
     *
     * <p>The notification is a hint: the capture reads the real state of the election when it
     * wakes up, and the poll renews the watch all the same (a watch of ZooKeeper is one-shot).
     *
     * @param listener the listener
     * @return whether the backend tells the changes of the election
     */
    @Override
    public boolean addListener(LeaderElectorListener listener) {
        this.listener = listener;
        return true;
    }

    /**
     * Registers the listener that is told when the state of the connection to the ensemble changes.
     *
     * <p>The client of Curator knows the state of the connection: the connection is broken (the
     * session can still be alive), the session is expired (the node of the candidate is gone, so
     * the leadership is lost), the connection is back. The listener is told as soon as it happens,
     * so that the capture does not have to wait for its next check to give the leadership up.
     *
     * <p>The notification is a hint: the capture reads the real state of the election when it wakes
     * up. The state of the connection decides nothing on its own.
     *
     * @param listener the listener
     * @return whether the backend tells the state of its connection
     */
    @Override
    public boolean addConnectionListener(ElectionConnectionListener listener) {
        this.connectionListener = listener;
        // The client is the one that knows the state of the connection: it is told about every
        // change of it.
        client.getConnectionStateListenable().addListener(curatorConnectionListener);
        return true;
    }

    /**
     * @return the state of the connection to the ensemble
     */
    @Override
    public ElectionConnectionState connectionState() {
        ElectionConnectionState state = this.connectionState;
        if (state != ElectionConnectionState.UNKNOWN) {
            return state;
        }
        // The client has not told anything yet: it was connected before the listener was
        // registered, and the client knows whether it is connected.
        try {
            if (client.getZookeeperClient().isConnected()) {
                return ElectionConnectionState.CONNECTED;
            }
        } catch (Exception e) {
            // the client is closed: the state is unknown
        }
        return ElectionConnectionState.UNKNOWN;
    }

    /**
     * The state of the connection to the ensemble changed.
     *
     * <p>The states of Curator are mapped to the states of the SPI:
     *
     * <ul>
     *     <li>{@code CONNECTED} and {@code RECONNECTED} — the connection is up;</li>
     *     <li>{@code SUSPENDED} — the connection is broken, but the session can still be alive: the
     *         node of the candidate is still there, and the leadership can still be held;</li>
     *     <li>{@code READ_ONLY} — the connection cannot write any more, so the election cannot be
     *         used: it is told as a disconnection;</li>
     *     <li>{@code LOST} — the session is gone: the node of the candidate is gone with it, and the
     *         leadership is lost for good.</li>
     * </ul>
     *
     * <p>The method is not synchronized on purpose: it is called by the event thread of the client,
     * and that thread must not wait for the election (a read of the ensemble can block for the
     * timeout of the connection).
     *
     * <p>It is not private on purpose: it is the seam of the tests, which drive the states of the
     * client without breaking the connection of a real ensemble.
     *
     * @param newState the state that the client reports
     */
    void connectionChanged(ConnectionState newState) {
        ElectionConnectionState state;
        switch (newState) {
            case CONNECTED:
            case RECONNECTED:
                state = ElectionConnectionState.CONNECTED;
                break;
            case SUSPENDED:
            case READ_ONLY:
                state = ElectionConnectionState.DISCONNECTED;
                break;
            case LOST:
                state = ElectionConnectionState.LOST;
                break;
            default:
                state = ElectionConnectionState.UNKNOWN;
                break;
        }
        ElectionConnectionState before = this.connectionState;
        this.connectionState = state;
        if (state == ElectionConnectionState.LOST) {
            // The session is gone: the node of the candidate is gone with it. The leadership is
            // lost, and the process has to take over again (with a new node) when it can.
            this.leader = false;
            this.myNode = null;
        }
        if (before == state) {
            return;
        }
        LOG.log(
                state == ElectionConnectionState.LOST ? Level.WARNING : Level.FINE,
                "The connection of the election " + electionPath + " is "
                        + state.name().toLowerCase() + " (" + newState + ")");
        ElectionConnectionListener l = this.connectionListener;
        if (l == null) {
            return;
        }
        try {
            l.connectionChanged(
                    state, "the connection of the ensemble is " + state.name().toLowerCase() + " (" + newState + ")");
        } catch (Exception e) {
            // The listener must not break the client: the capture reads the state of the election
            // all the same.
            LOG.log(Level.FINE, "Failed to tell that the connection of " + electionPath + " changed", e);
        }
    }

    /**
     * The lease of the leadership: the timeout of the session of the ensemble.
     *
     * <p>The node of the candidate is ephemeral: it disappears with the session of the client, and
     * the session of a client that does not talk to the ensemble expires. That is what bounds the
     * failover of a frozen leader.
     *
     * @return the lease of the leadership (ms)
     */
    @Override
    public long leaseMs() {
        return this.leaseMs;
    }

    /**
     * The lock of this election: the candidate node of this process is ephemeral, so it is gone
     * when the session expires. The offset storage checks it in the same transaction that takes
     * the fencing token of a term.
     *
     * @return the lock of this election
     */
    @Override
    public LeadershipLock lock() {
        String node = this.myNode;
        if (node == null) {
            return LeadershipLock.none();
        }
        return new LeadershipLock("zookeeper", instance, node, node);
    }

    /**
     * @return the root of the election (the path of the znode)
     */
    public String electionPath() {
        return electionPath;
    }

    /**
     * @return the identity of the stream this election belongs to
     */
    public String sourceId() {
        return sourceId;
    }

    @Override
    public void close() {
        this.closed = true;
        this.listener = null;
        this.connectionListener = null;
        try {
            client.getConnectionStateListenable().removeListener(curatorConnectionListener);
        } catch (Exception e) {
            LOG.log(Level.FINE, "Failed to remove the listener of the connection of " + electionPath, e);
        }
        release();
        if (client.getState() != CuratorFrameworkState.STOPPED) {
            client.close();
        }
    }

    /**
     * Makes sure that the root of the election exists.
     *
     * <p>The root is a persistent node: it outlives the candidates and it is the parent of the
     * ephemeral nodes. It is created by the first candidate that joins, and it is left behind when
     * every candidate has left — a later election reuses it.
     *
     * @throws Exception when the root cannot be created
     */
    private void ensureRoot() throws Exception {
        try {
            client.create().creatingParentsIfNeeded().forPath(electionPath, new byte[0]);
            // The node was just created: this is the moment where the backend can tell that the
            // ensemble accepted the identity of the client and applied the ACL.
            ZkAcls.verify(client, electionPath, acl);
        } catch (org.apache.zookeeper.KeeperException.NodeExistsException e) {
            // the root is already there, which is the normal case
            ZkAcls.checkPermissive(client, electionPath, acl);
        } catch (org.apache.zookeeper.KeeperException.InvalidACLException e) {
            // The ensemble cannot bind the node to an identity: the client did not authenticate
            throw ZkAcls.refused(electionPath, e);
        }
    }

    /**
     * Makes sure that this process has a candidate node.
     *
     * <p>The node is created when it is missing, which happens after a session that expired.
     *
     * @param children the candidates that are known
     * @return the full path of the candidate node of this process
     * @throws Exception when the node cannot be created
     */
    private String ensureNode(List<String> children) throws Exception {
        String node = this.myNode;
        if (node != null && children.contains(name(node))) {
            return node;
        }
        String created = client.create()
                .creatingParentsIfNeeded()
                .withMode(CreateMode.EPHEMERAL_SEQUENTIAL)
                .forPath(electionPath + "/" + NODE_PREFIX, new byte[0]);
        this.myNode = created;
        return created;
    }

    /**
     * @return the candidates of the election
     * @throws Exception when the candidates cannot be read
     */
    private List<String> children() throws Exception {
        // The watch is attached to the read: the candidates are read and their change is watched
        // in one go. A watch of ZooKeeper is one-shot, so the next read watches again - the poll
        // reads them anyway, and a notification that is lost costs one interval of the poll.
        // The watcher is the same object every time, so the client of ZooKeeper keeps one watcher
        // for the path and not one per read.
        return client.getChildren().usingWatcher(candidatesWatcher).forPath(electionPath);
    }

    /**
     * The candidates of the election changed: a candidate joined or left, so the leadership may
     * have been taken or given back.
     *
     * <p>The listener wakes the capture up, and the capture reads the real state of the election.
     * The notification itself decides nothing: it can be repeated, out of order or lost.
     *
     * @param event the event of the change
     */
    private void candidatesChanged(WatchedEvent event) {
        if (this.closed) {
            return;
        }
        // A watch of ZooKeeper is one-shot: it is armed again, so that the next change is told as
        // well. The read is what arms the watch, and it is the same watcher every time, so the
        // client of ZooKeeper keeps one watcher for the path.
        watchAgain();
        LeaderElectorListener l = this.listener;
        if (l == null) {
            return;
        }
        try {
            l.electionChanged("the candidates of the election joined or left (" + event.getType() + ")");
        } catch (Exception e) {
            // The listener must not break the watch: the capture reads the state of the election
            // all the same, and the next read watches the candidates again.
            LOG.log(Level.FINE, "Failed to tell that the candidates of " + electionPath + " changed", e);
        }
    }

    /**
     * Arms the watch of the candidates again.
     *
     * <p>It happens on a thread of its own: the event thread of the client must not wait for the
     * ensemble (it delivers the other events, the end of the session among them).
     */
    private void watchAgain() {
        Thread t = new Thread(this::watchTheCandidates, "cdc-ha-zk-watch");
        t.setDaemon(true);
        t.start();
    }

    /**
     * Reads the candidates and arms the watch of their change.
     */
    private void watchTheCandidates() {
        try {
            children();
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // the root of the election does not exist (yet): the next read arms the watch again
        } catch (Exception e) {
            LOG.log(Level.FINE, "Failed to watch the candidates of " + electionPath + ": " + e.getMessage());
        }
    }

    /**
     * @param children the candidates
     * @param myName   the name of the candidate node of this process
     * @return whether this process has the lowest sequence number
     */
    private static boolean isLowest(List<String> children, String myName) {
        String lowest = null;
        for (String child : children) {
            if (!child.startsWith(NODE_PREFIX)) {
                continue;
            }
            if (lowest == null || child.compareTo(lowest) < 0) {
                lowest = child;
            }
        }
        return myName.equals(lowest);
    }

    /**
     * @param path the full path of a node
     * @return the last segment of the path
     */
    private static String name(String path) {
        int i = path.lastIndexOf('/');
        return i < 0 ? path : path.substring(i + 1);
    }
}
