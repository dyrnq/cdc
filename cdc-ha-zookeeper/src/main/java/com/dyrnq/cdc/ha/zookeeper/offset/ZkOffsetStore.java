package com.dyrnq.cdc.ha.zookeeper.offset;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.api.transaction.CuratorTransaction;
import org.apache.curator.framework.api.transaction.CuratorTransactionFinal;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import com.dyrnq.cdc.ha.zookeeper.ZkAclException;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.ha.zookeeper.ZkPaths;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Shared offset storage in ZooKeeper.
 *
 * <p>The offset of a source lives in one znode:
 *
 * <pre>{@code
 * /cdc/10.0.0.9:3306/offset    {"epoch":3,"file":"mysql-bin.000004","position":25969,...}
 * }</pre>
 *
 * <p><b>Why it has to be shared</b>: when a replica takes over the stream, it has to continue
 * exactly where the previous leader stopped. A local file would leave the standby with its own
 * (stale or missing) offset: it would either replay a part of the stream or skip a part of it.
 *
 * <p><b>Fencing</b>: every leadership term gets its own {@code epoch}, which is bumped when the
 * term starts. The epoch of the payload says which term wrote the offset.
 *
 * <p><b>The token lives in a znode of its own</b>: the token is not the epoch of the payload, it is
 * the number that the znode {@code /cdc/10.0.0.9:3306/offset-term} holds. The token has to
 * outlive the backup and the restore of the offset: an operator who restores the znode of the
 * offset from a backup would restore the epoch of the payload as well, and the leader that was
 * fenced out would write again (the payload would match its epoch) while the real leader would be
 * fenced out in return. With the token in a znode of its own, the restore of the offset does not
 * move the token: the fenced out leader stays fenced out.
 *
 * <p>The znode of the token is also what tells <b>a reset</b> and <b>a first start</b> apart: the
 * znode of the token is there and the znode of the offset is not, then the storage has been
 * emptied (or restored) behind the back of the capture. The capture does not know where it is any
 * more, so it does not write an offset and says what has to be repaired (see
 * {@link OffsetStoreResetException}).
 *
 * <p><b>The identity of the term</b>: the version of the data of the znode of the token is the
 * condition of the write of the offset, but it is a condition that <b>can be reused</b>: the
 * version of the data of a znode that was deleted and created again starts over at zero, so a
 * leader that was replaced passes the check again and overwrites the offset of the leader that
 * replaced it (the ABA problem). The version is therefore not the whole condition: every term
 * also has an <b>identity of its own</b>, a token that is not reused, and the identity lives in a
 * znode of its own under the znode of the token:
 *
 * <pre>{@code
 * /cdc/10.0.0.9:3306/offset-term            7              (the token)
 * /cdc/10.0.0.9:3306/offset-term/id-<token> 7              (the identity of the term)
 * }</pre>
 *
 * <p>The identity of a term is removed when another term is taken, in the same transaction that
 * bumps the token. A leader that has been replaced therefore loses its identity at the very
 * moment the leader that replaced it takes the term, and the check of the identity is part of the
 * transaction that writes the offset: the write of a leader whose identity is gone is refused,
 * whatever the version of the znode of the token is.
 *
 * <p><b>The compare-and-set</b>: the version of the data of a znode ({@code dataVersion}) is
 * incremented on every write and it can be used as a condition of a write. It is the counterpart
 * of the {@code UPDATE ... WHERE epoch = ?} of the MySQL storage:
 *
 * <ul>
 *     <li>{@link #beginTerm()} reads the znode of the token and its version, bumps the epoch and
 *         writes it back <b>with the version it has read</b>. When the version has moved in the
 *         meantime the write is rejected by the server and the term is started again with the
 *         fresh state;</li>
 *     <li>{@link #save(BinlogOffset)} writes the offset with the version of the znode of the
 *         offset and checks the version of the znode of the token <b>and the identity of the
 *         term</b> <b>in the same transaction</b>: a leader that has been replaced cannot slip in
 *         between the check and the write.</li>
 * </ul>
 *
 * <p>Because the epoch is only bumped by a successful compare-and-set, it grows monotonically and
 * two candidates that try to take over at the same time cannot both win: the loser writes an
 * offset with a stale epoch and is fenced on its first write.
 *
 * <p><b>A payload that cannot be read is not an empty node</b>: the payload of a term that has not
 * written an offset yet is empty, and it means "no offset yet". A payload that cannot be parsed
 * (or that holds an offset that cannot be used) is a broken offset: the storage throws
 * {@link OffsetStoreCorruptedException} and the capture fails fast. Answering "there is no offset"
 * would make the capture start at the current position of the source and skip the increments of
 * the window.
 *
 * <p>The broken payload is <b>never overwritten</b>: a term cannot be started on top of it. The
 * bytes that cannot be read are the evidence of the breakage, and an operator has to repair the
 * node (or delete it) before the capture goes on.
 */
public class ZkOffsetStore implements OffsetStore {

    private static final Logger LOG = Logger.getLogger(ZkOffsetStore.class.getName());

    /**
     * How often a compare-and-set is retried before it is given up.
     */
    private static final int MAX_CAS_ATTEMPTS = 5;

    /**
     * The prefix of the name of the znode that holds the identity of a term.
     *
     * <p>The znode is a child of the znode of the token, and its name holds a token that is not
     * reused. The prefix tells the identities of the terms apart from anything else that may
     * live under the znode of the token.
     */
    private static final String IDENTITY_PREFIX = "id-";

    private final CuratorFramework client;

    private final String offsetPath;

    /**
     * The znode that holds the token of the leadership. It is a sibling of the znode of the
     * offset, so that the backup and the restore of the offset do not move the token.
     */
    private final String termPath;

    private final String sourceId;

    /**
     * The identity of the place where the nodes live: the connection string of the ensemble. The
     * lock of the election is only checked when it lives in the same ensemble.
     */
    private final String instance;

    /**
     * The ACL of the node of the offset. It is checked right after the node is created: the
     * ensemble has to bind the node to the identity of the client, otherwise the node is not
     * protected at all.
     */
    private final List<ACL> acl;

    private final ObjectMapper mapper;

    private volatile long epoch;

    /**
     * Whether the warning about a lock that cannot be checked has already been written.
     */
    private volatile boolean warned;

    /**
     * The version of the znode of the token when the term was taken. It is the condition of the
     * write of the offset: the version moves with every term, so a leader that has been replaced
     * cannot write any more.
     */
    private volatile int termVersion = -1;

    /**
     * The znode that holds the identity of the term of this process.
     *
     * <p>It is a child of the znode of the token, and it is removed when another term is taken.
     * The check of its presence is the condition of the write of the offset: the version of the
     * znode of the token is not enough, because the version of a znode that was deleted and
     * created again starts over (the ABA problem).
     */
    private volatile String identity;

    public ZkOffsetStore(CuratorFramework client, String offsetPath, String sourceId, List<ACL> acl) {
        this(client, offsetPath, sourceId, acl, "");
    }

    public ZkOffsetStore(CuratorFramework client, String offsetPath, String sourceId, List<ACL> acl, String instance) {
        this.client = client;
        this.offsetPath = offsetPath;
        this.termPath = ZkPaths.termPath(offsetPath);
        this.sourceId = sourceId;
        this.instance = instance;
        this.acl = acl == null || acl.isEmpty() ? ZooDefs.Ids.OPEN_ACL_UNSAFE : acl;
        this.mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    /**
     * Reads the offset of this source.
     *
     * <p>A node that does not exist (or that holds nothing) is the first start of this source:
     * there is no offset yet. A node that holds a payload that <b>cannot be used</b> is not the
     * same: the capture has to know that the offset was lost (it fails fast), instead of starting
     * at the current position of the source and skipping the increments of the window.
     *
     * @return the offset, or {@code null} when there is none yet
     * @throws IllegalStateException when the storage cannot be read: a failed read must not be
     *         mistaken for "there is no offset", otherwise the capture would restart from the
     *         current position of the server and silently skip the increment in between
     * @throws OffsetStoreCorruptedException when the node holds a payload that cannot be used
     */
    @Override
    public BinlogOffset load() {
        byte[] data;
        try {
            data = client.getData().forPath(offsetPath);
        } catch (KeeperException.NoNodeException e) {
            return null;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read the offset from " + offsetPath + ": " + e.getMessage(), e);
        }
        if (data == null || data.length == 0) {
            // the node is there but it holds nothing: there is no offset yet
            return null;
        }
        ZkOffset stored = read(data);
        if (stored.isEmpty()) {
            // the payload of a term that has not written an offset yet: there is no offset,
            // and nothing was lost
            return null;
        }
        if (stored.file == null || stored.file.isBlank()) {
            throw new OffsetStoreCorruptedException(
                    "the offset payload of " + offsetPath + " cannot be used: it does not hold a binlog file");
        }
        if (stored.position <= 0) {
            throw new OffsetStoreCorruptedException("the offset payload of " + offsetPath + " cannot be used:"
                    + " the position of the file " + stored.file + " is " + stored.position);
        }
        BinlogOffset offset = new BinlogOffset(stored.file, stored.position);
        offset.setGtid(stored.gtid == null ? "" : stored.gtid);
        offset.setEventTs(stored.eventTs);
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
     * @throws OffsetStoreResetException when the storage has been reset (the znode of the offset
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
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Stat offsetStat = new Stat();
            try {
                client.getData().storingStatIn(offsetStat).forPath(offsetPath);
            } catch (KeeperException.NoNodeException e) {
                // The record of the offset is gone: the storage has been reset. The offset is not
                // written: the capture does not know where it is.
                throw resetException();
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to save the offset into " + offsetPath + ": " + e.getMessage(), e);
            }
            ZkOffset payload = new ZkOffset(
                    epoch,
                    offset.getFile(),
                    offset.getPosition(),
                    offset.getGtid() == null ? "" : offset.getGtid(),
                    offset.getEventTs());
            try {
                // The check of the identity of the term, the check of the token and the write of
                // the offset are one transaction: the leader that has been replaced cannot slip
                // in between them.
                client.inTransaction()
                        .check()
                        .forPath(identity)
                        .and()
                        .check()
                        .withVersion(termVersion)
                        .forPath(termPath)
                        .and()
                        .setData()
                        .withVersion(offsetStat.getVersion())
                        .forPath(offsetPath, write(payload))
                        .and()
                        .commit();
                return;
            } catch (KeeperException.NoNodeException e) {
                // A node of the transaction is gone. The identity of the term is the one that
                // tells a takeover from a reset: when it is gone, another term has taken over
                // and this process is fenced out.
                if (!identityExists()) {
                    throw new OffsetFencedException("The offset write was rejected: the term " + epoch + " of "
                            + sourceId + " is not the current one any more (the identity of the term is gone), the"
                            + " leadership has been taken over");
                }
                // The znode of the offset is gone: the storage has been reset.
                throw resetException();
            } catch (KeeperException.BadVersionException e) {
                // The token has moved on (the writer has been fenced), or the znode of the offset
                // has been written in the meantime (the state is read again and the write is done
                // again).
                long current = readTermEpoch();
                if (current != epoch) {
                    throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                            + " has been taken over (epoch " + epoch + " is not the current one, it is " + current
                            + ")");
                }
                continue;
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to save the offset into " + offsetPath + ": " + e.getMessage(), e);
            }
        }
        throw new OffsetFencedException("The offset write was rejected: the node " + offsetPath + " of " + sourceId
                + " keeps changing, the leadership of " + sourceId + " has been taken over");
    }

    /**
     * Starts a new leadership term: bumps the fencing token and keeps it locally.
     *
     * <p>The token is bumped in the znode of the token, and the bump is a compare-and-set: two
     * candidates that try to take over at the same time cannot both get the same token.
     *
     * @return the new epoch
     * @throws OffsetStoreResetException when the storage has been reset: the znode of the token is
     *                                    there and the znode of the offset is not
     */
    @Override
    public long beginTerm() {
        return startTerm(null);
    }

    /**
     * Starts a new leadership term, but only while the lock of the election is held.
     *
     * <p>The check of the lock and the bump of the token are one transaction: a process that has
     * lost the leadership does not bump the token, so it cannot push the token above the one of the
     * leader that replaced it.
     *
     * @param lock the lock of the election
     * @return the new epoch
     * @throws OffsetFencedException     when the lock is not held anymore: the term is not taken
     * @throws OffsetStoreResetException when the storage has been reset: the znode of the token is
     *                                    there and the znode of the offset is not
     */
    @Override
    public long beginTerm(LeadershipLock lock) {
        if (!checkable(lock)) {
            return startTerm(null);
        }
        return startTerm(lock);
    }

    /**
     * Whether the lock of the election can be checked from here: it has to live in this ensemble.
     *
     * @param lock the lock of the election
     * @return whether the lock can be checked
     */
    private boolean checkable(LeadershipLock lock) {
        if (lock == null || !lock.present()) {
            return false;
        }
        if (!"zookeeper".equals(lock.backend()) || !lock.instance().equals(instance)) {
            if (!warned) {
                warned = true;
                LOG.warning("The lock of the election (" + lock + ") does not live in the ensemble of the offset ("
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
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Stat termStat = new Stat();
            byte[] termData = null;
            try {
                termData = client.getData().storingStatIn(termStat).forPath(termPath);
            } catch (KeeperException.NoNodeException e) {
                // the znode of the token does not exist yet
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to start a new leadership term on " + termPath + ": " + e.getMessage(), e);
            }
            Stat offsetStat = new Stat();
            byte[] offsetData = null;
            try {
                offsetData = client.getData().storingStatIn(offsetStat).forPath(offsetPath);
            } catch (KeeperException.NoNodeException e) {
                // the znode of the offset does not exist yet
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to read the offset from " + offsetPath + ": " + e.getMessage(), e);
            }
            // The offset itself is kept: only the token is bumped. The new leader has to resume
            // from the position of the previous one, so clearing the payload here would make it
            // start from the current position of the server and skip the increment in between.
            // A payload that cannot be read stops the term: it must not be overwritten here (the
            // bytes of a broken payload are the evidence of the breakage, and the capture has to
            // decide what happens - the policy of a corrupted offset).
            ZkOffset stored = offsetData == null ? null : read(offsetData);
            if (termData != null && offsetData == null) {
                // The token is there and the offset is not: the storage has been emptied (or
                // restored from a backup) behind the back of the capture. The offset must not be
                // rebuilt here: the capture would not know where it is.
                throw resetException();
            }
            // The token starts from the epoch of the offset, so that it does not go back when a
            // deployment that ran the previous version is upgraded.
            long current = termData == null ? 0L : readEpoch(termData);
            if (termData == null && stored != null) {
                current = stored.epoch;
            }
            long next = current + 1;
            // The identity of the term: a token that is not reused. It is the condition that
            // fences a leader that was replaced when the znode of the token was deleted and
            // created again: the version of the data of that znode starts over in that case.
            String identityOfTerm = identityOf(newToken());
            // Whether the token is created by this attempt: the token does not exist yet, so the
            // only node that can be gone is the candidate node of the election.
            boolean creating = false;
            try {
                if (offsetData == null) {
                    // the first start of this source: the znode of the offset is created empty
                    createOffsetNode();
                }
                Stat written = new Stat();
                CuratorTransaction ops = client.inTransaction();
                if (lock != null) {
                    // The check of the lock and the bump of the token are one transaction: a
                    // process that has lost the leadership does not bump the token, so it
                    // cannot push the token above the one of the leader that replaced it.
                    ops.check().forPath(lock.key()).and();
                }
                CuratorTransactionFinal tail;
                if (termData == null) {
                    creating = true;
                    // The token and the identity of the term are created in one transaction: a
                    // leader whose identity is not there cannot write an offset.
                    tail = ops.create().forPath(termPath, writeTerm(next)).and();
                    written.setVersion(0);
                } else {
                    // The bump of the token is a compare-and-set: two candidates that try to take
                    // over at the same time cannot both win.
                    tail = ops.setData()
                            .withVersion(termStat.getVersion())
                            .forPath(termPath, writeTerm(next))
                            .and();
                    written.setVersion(termStat.getVersion() + 1);
                    // The identities of the terms that came before are removed: a leader that has
                    // been replaced loses its identity in the very transaction that takes the
                    // term away from it.
                    for (String child : identities()) {
                        tail = tail.delete().forPath(termPath + "/" + child).and();
                    }
                }
                tail = tail.create()
                        .forPath(identityOfTerm, writeIdentity(next))
                        .and();
                if (stored != null) {
                    // The epoch of the payload says which term owns the offset. It fences the
                    // replicas that run the previous version of the capture.
                    ZkOffset payload = new ZkOffset(next, stored.file, stored.position, stored.gtid, stored.eventTs);
                    tail = tail.setData()
                            .withVersion(offsetStat.getVersion())
                            .forPath(offsetPath, write(payload))
                            .and();
                }
                tail.commit();
                if (creating) {
                    // The node was just created: this is the moment where the backend can tell
                    // that the ensemble accepted the identity of the client and applied the ACL.
                    ZkAcls.verify(client, termPath, acl);
                } else {
                    // The node was created by a previous run: it keeps the ACL it was created
                    // with, so it can be more permissive than the one of the backend.
                    ZkAcls.checkPermissive(client, termPath, acl);
                }
                this.termVersion = written.getVersion();
                this.epoch = next;
                this.identity = identityOfTerm;
                LOG.info("New leadership term: source=" + sourceId + " epoch=" + next + " node=" + offsetPath + " term="
                        + termPath);
                ZkAcls.checkParents(client, offsetPath, acl);
                return next;
            } catch (KeeperException.NoNodeException e) {
                // A node of the transaction is gone: either the candidate node of the election
                // (the leadership is lost) or the znode of the token (the storage has been reset).
                // When the token is created, the only node that can be gone is the candidate node
                // of the election: the token is created by the transaction itself.
                if (lock != null && (creating || termExists())) {
                    throw new OffsetFencedException("The leadership of " + sourceId + " is not held anymore (the node "
                            + lock.key() + " of the election is gone): the term is not taken, so that the leader that"
                            + " replaced this process is not fenced out");
                }
                throw resetException();
            } catch (KeeperException.BadVersionException | KeeperException.NodeExistsException e) {
                // Somebody else took the term in the meantime: the state is read again and the
                // epoch is bumped on top of it
                continue;
            } catch (KeeperException.InvalidACLException e) {
                // The ensemble cannot bind the node to an identity: the client did not authenticate
                throw ZkAcls.refused(offsetPath, e);
            } catch (ZkAclException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to start a new leadership term on " + termPath + ": " + e.getMessage(), e);
            }
        }
        throw new IllegalStateException(
                "Failed to start a new leadership term on " + termPath + ": the node keeps changing");
    }

    /**
     * @return whether the znode of the token is still there
     */
    private boolean termExists() {
        try {
            return client.checkExists().forPath(termPath) != null;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * A token that is not reused.
     *
     * <p>It is the name of the znode that holds the identity of a term. It has to be unique for
     * every term of every source: a token that was used before would give the write right back to
     * a leader that was fenced out.
     *
     * @return the token
     */
    private String newToken() {
        return UUID.randomUUID().toString();
    }

    /**
     * The znode that holds the identity of a term.
     *
     * @param token the token of the term
     * @return the path of the znode
     */
    private String identityOf(String token) {
        return termPath + "/" + IDENTITY_PREFIX + token;
    }

    /**
     * The identities of the terms that are stored under the znode of the token.
     *
     * @return the names of the children that hold an identity
     */
    private List<String> identities() {
        try {
            List<String> children = client.getChildren().forPath(termPath);
            List<String> found = new ArrayList<>();
            for (String child : children) {
                if (child.startsWith(IDENTITY_PREFIX)) {
                    found.add(child);
                }
            }
            return found;
        } catch (KeeperException.NoNodeException e) {
            // the znode of the token is gone: there is no identity left
            return List.of();
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to read the identities of the terms of " + sourceId + ": " + e.getMessage(), e);
        }
    }

    /**
     * @return whether the identity of the term of this process is still there
     */
    private boolean identityExists() {
        try {
            return client.checkExists().forPath(identity) != null;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to check the identity of the term of " + sourceId + ": " + e.getMessage(), e);
        }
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
     * <p>It is the token of the znode of the term, not the token of this process: a standby reads
     * it and sees the term of the leader it waits for.
     *
     * @return the token of the stored term (0 when the storage holds no term)
     */
    @Override
    public long currentEpoch() {
        try {
            byte[] data = client.getData().forPath(termPath);
            return readEpoch(data);
        } catch (KeeperException.NoNodeException e) {
            // the znode of the term does not exist yet: no term has been started
            return 0L;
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
     * @return the path of the znode that holds the offset
     */
    public String offsetPath() {
        return offsetPath;
    }

    /**
     * @return the path of the znode that holds the token of the leadership
     */
    public String termPath() {
        return termPath;
    }

    @Override
    public String type() {
        return "zookeeper";
    }

    /**
     * The offset lives in the ensemble, so every replica of the same job sees the same offset.
     *
     * @return always {@code true}
     */
    @Override
    public boolean shared() {
        return true;
    }

    @Override
    public void close() {
        if (client.getState() != CuratorFrameworkState.STOPPED) {
            client.close();
        }
    }

    /**
     * Creates the znode of the offset when it does not exist yet.
     *
     * @throws Exception when the znode cannot be created
     */
    private void createOffsetNode() throws Exception {
        try {
            client.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.PERSISTENT)
                    .forPath(offsetPath, write(new ZkOffset(0L, "", 0L, "", 0L)));
            ZkAcls.verify(client, offsetPath, acl);
        } catch (KeeperException.NodeExistsException e) {
            // somebody else created it in the meantime: nothing to do
        }
    }

    /**
     * Reads the token that the znode of the token holds.
     *
     * @return the token, or {@code -1} when the znode is gone
     */
    private long readTermEpoch() {
        try {
            byte[] data = client.getData().forPath(termPath);
            return readEpoch(data);
        } catch (KeeperException.NoNodeException e) {
            return -1L;
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to read the term of " + sourceId + ": " + e.getMessage(), e);
            return -1L;
        }
    }

    /**
     * @param data the payload of the znode
     * @return the epoch of the payload (0 when it cannot be read)
     */
    private long readEpoch(byte[] data) {
        if (data == null || data.length == 0) {
            return 0L;
        }
        try {
            return Long.parseLong(new String(data, StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException e) {
            LOG.log(Level.WARNING, "The token of " + sourceId + " is not a number: " + e.getMessage());
            return 0L;
        }
    }

    /**
     * @param epoch the token of the term
     * @return the payload of the znode of the token
     */
    private byte[] writeTerm(long epoch) {
        return String.valueOf(epoch).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * @param epoch the epoch of the term
     * @return the payload of the znode of the identity: the epoch of the term it belongs to
     */
    private byte[] writeIdentity(long epoch) {
        return String.valueOf(epoch).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The reason why the storage cannot be used: the znode of the offset is gone and the znode of
     * the token is still there, so the storage has been emptied (or restored) behind the back of
     * the capture.
     *
     * @return the exception
     */
    private OffsetStoreResetException resetException() {
        return new OffsetStoreResetException("The offset of " + sourceId + " is gone from " + offsetPath
                + " while the term " + epoch + " is still the current one: the storage has been reset (it was"
                + " emptied, or it was restored from a backup). The offset is not written: the capture does not know"
                + " where it is. Restore the record of the offset, or empty the record of the term as well (the"
                + " capture then starts from the beginning, and the window that was lost is lost).");
    }

    /**
     * @param data the payload of the znode
     * @return the payload, or {@code null} when there is none
     * @throws OffsetStoreCorruptedException when the payload cannot be read: it is not an empty
     *         storage, it is a broken one, and it must not be overwritten
     */
    private ZkOffset read(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try {
            return mapper.readValue(data, ZkOffset.class);
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to read the offset payload: " + e.getMessage(), e);
            throw new OffsetStoreCorruptedException(
                    "the offset payload of " + offsetPath + " cannot be read: " + e.getMessage(), e);
        }
    }

    /**
     * @param offset the payload
     * @return the serialized payload
     */
    private byte[] write(ZkOffset offset) {
        try {
            return mapper.writeValueAsBytes(offset);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to serialize the offset: " + e.getMessage(), e);
        }
    }
}
