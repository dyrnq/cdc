package com.dyrnq.cdc.ha.zookeeper.offset;

import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import com.dyrnq.cdc.ha.zookeeper.ZkAclException;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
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
 * term starts. The epoch is stored in the payload of the znode, and a write is only accepted when
 * the epoch of the payload is still the current one. A leader that has been replaced can no longer
 * overwrite the offset of the new leader — the write is rejected with an
 * {@link OffsetFencedException}.
 *
 * <p><b>The compare-and-set</b>: the version of the data of a znode ({@code dataVersion}) is
 * incremented on every write and it can be used as a condition of a write. It is the counterpart
 * of the {@code UPDATE ... WHERE epoch = ?} of the MySQL storage:
 *
 * <ul>
 *     <li>{@link #beginTerm()} reads the payload and its version, bumps the epoch and writes it
 *         back <b>with the version it has read</b>. When the version has moved in the meantime the
 *         write is rejected by the server and the term is started again with the fresh state;</li>
 *     <li>{@link #save(BinlogOffset)} does the same, but it also checks that the epoch of the
 *         payload is still the one of this process.</li>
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

    private final CuratorFramework client;

    private final String offsetPath;

    private final String sourceId;

    /**
     * The ACL of the node of the offset. It is checked right after the node is created: the
     * ensemble has to bind the node to the identity of the client, otherwise the node is not
     * protected at all.
     */
    private final List<ACL> acl;

    private final ObjectMapper mapper;

    private volatile long epoch;

    public ZkOffsetStore(CuratorFramework client, String offsetPath, String sourceId, List<ACL> acl) {
        this.client = client;
        this.offsetPath = offsetPath;
        this.sourceId = sourceId;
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
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Stat stat = new Stat();
            byte[] data;
            try {
                data = client.getData().storingStatIn(stat).forPath(offsetPath);
            } catch (KeeperException.NoNodeException e) {
                throw new OffsetFencedException("The offset write was rejected: the node " + offsetPath + " of "
                        + sourceId + " is gone, the leadership has been taken over");
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to save the offset into " + offsetPath + ": " + e.getMessage(), e);
            }
            long stored = readEpoch(data);
            if (stored != epoch) {
                throw new OffsetFencedException("The offset write was rejected: the leadership of " + sourceId
                        + " has been taken over (epoch " + epoch + " is not the current one, it is " + stored + ")");
            }
            ZkOffset payload = new ZkOffset(
                    epoch,
                    offset.getFile(),
                    offset.getPosition(),
                    offset.getGtid() == null ? "" : offset.getGtid(),
                    offset.getEventTs());
            try {
                client.setData().withVersion(stat.getVersion()).forPath(offsetPath, write(payload));
                return;
            } catch (KeeperException.BadVersionException e) {
                // Somebody wrote in the meantime: the epoch may have moved on, so it is read again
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
     * @return the new epoch
     */
    @Override
    public long beginTerm() {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            Stat stat = new Stat();
            byte[] data = null;
            try {
                data = client.getData().storingStatIn(stat).forPath(offsetPath);
            } catch (KeeperException.NoNodeException e) {
                // the node does not exist yet
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to start a new leadership term on " + offsetPath + ": " + e.getMessage(), e);
            }
            // The offset itself is kept: only the epoch is bumped. The new leader has to resume
            // from the position of the previous one, so clearing the payload here would make it
            // start from the current position of the server and skip the increment in between.
            // A payload that cannot be read stops the term: it must not be overwritten here (the
            // bytes of a broken payload are the evidence of the breakage, and the capture has to
            // decide what happens - the policy of a corrupted offset).
            ZkOffset stored = read(data);
            long next = (stored == null ? 0L : stored.epoch) + 1;
            ZkOffset payload = new ZkOffset(
                    next,
                    stored == null ? "" : stored.file,
                    stored == null ? 0L : stored.position,
                    stored == null ? "" : stored.gtid,
                    stored == null ? 0L : stored.eventTs);
            try {
                if (data == null) {
                    client.create()
                            .creatingParentsIfNeeded()
                            .withMode(CreateMode.PERSISTENT)
                            .forPath(offsetPath, write(payload));
                    // The node was just created: this is the moment where the backend can tell
                    // that the ensemble accepted the identity of the client and applied the ACL.
                    ZkAcls.verify(client, offsetPath, acl);
                } else {
                    client.setData().withVersion(stat.getVersion()).forPath(offsetPath, write(payload));
                    // The node was created by a previous run: it keeps the ACL it was created
                    // with, so it can be more permissive than the one of the backend.
                    ZkAcls.checkPermissive(client, offsetPath, acl);
                }
                this.epoch = next;
                LOG.info("New leadership term: source=" + sourceId + " epoch=" + next + " node=" + offsetPath);
                ZkAcls.checkParents(client, offsetPath, acl);
                return next;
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
                        "Failed to start a new leadership term on " + offsetPath + ": " + e.getMessage(), e);
            }
        }
        throw new IllegalStateException(
                "Failed to start a new leadership term on " + offsetPath + ": the node keeps changing");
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
     * @return the path of the znode that holds the offset
     */
    public String offsetPath() {
        return offsetPath;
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
     * @param data the payload of the znode
     * @return the epoch of the payload (0 when it cannot be read)
     */
    private long readEpoch(byte[] data) {
        ZkOffset offset = read(data);
        return offset == null ? 0L : offset.epoch;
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
