package com.dyrnq.cdc.ha.zookeeper.offset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.ha.zookeeper.ZkClients;
import com.dyrnq.cdc.ha.zookeeper.ZkOptions;
import com.dyrnq.cdc.ha.zookeeper.ZkPaths;
import com.dyrnq.cdc.ha.zookeeper.election.ZkLeaderElector;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

/**
 * Tests of {@link ZkOffsetStore}, the shared offset storage of ZooKeeper.
 *
 * <p>They need a real ZooKeeper; when the local one is unavailable the tests are skipped.
 */
class ZkOffsetStoreTest {

    private static final String CONNECT = "127.0.0.1:2181";

    private static final String SOURCE_ID = "ha-test:3306";

    /**
     * A path of its own, so that the test does not touch the offset of a running capture.
     */
    private static final String TEST_PATH = "/cdc-test/offset/ha-test:3306/offset";

    /**
     * The root of the election of the tests.
     */
    private static final String ELECTION_PATH = "/cdc-test/election/ha-test:3306";

    private static CuratorFramework admin;

    @BeforeAll
    static void setUp() {
        try {
            admin = ZkClients.create(ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT))));
            if (!admin.blockUntilConnected(5, TimeUnit.SECONDS)) {
                admin = null;
            }
        } catch (Exception e) {
            admin = null;
        }
    }

    @BeforeEach
    void removeTheNode() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");
        try {
            admin.delete().deletingChildrenIfNeeded().forPath(TEST_PATH);
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // there was nothing to remove
        }
        try {
            // The token of the leadership has to go as well: a token that is left behind would
            // make the next test look like a storage that has been reset. The identity of the
            // term lives under it, so the children go with it.
            admin.delete().deletingChildrenIfNeeded().forPath(termPath());
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // there was nothing to remove
        }
        try {
            // The candidates of the election have to go as well: a candidate that is left behind
            // would keep the next test out of the leadership.
            admin.delete().deletingChildrenIfNeeded().forPath(ELECTION_PATH);
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // there was nothing to remove
        }
    }

    /**
     * @return the path of the znode that holds the token of the leadership
     */
    private static String termPath() {
        return ZkPaths.termPath(TEST_PATH);
    }

    @AfterAll
    static void tearDown() {
        if (admin != null) {
            try {
                admin.delete().deletingChildrenIfNeeded().forPath("/cdc-test");
            } catch (Exception ignored) {
                // test environment cleanup, a failure does not matter
            }
            admin.close();
        }
    }

    private static ZkOffsetStore store() {
        ZkOptions options = options();
        List<ACL> acl = ZkAcls.of(options);
        return new ZkOffsetStore(ZkClients.create(options, acl), TEST_PATH, SOURCE_ID, acl, options.connect());
    }

    /**
     * @return the options of the backend, the ones of the tests
     */
    private static ZkOptions options() {
        return ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT)));
    }

    /**
     * @return an election that competes for the lock of the tests
     */
    private static ZkLeaderElector elector() {
        ZkOptions options = options();
        List<ACL> acl = ZkAcls.of(options);
        return new ZkLeaderElector(ZkClients.create(options, acl), ELECTION_PATH, SOURCE_ID, acl, options.connect());
    }

    @Test
    @DisplayName("there is no offset before anything has been saved")
    void loadWithoutNode() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            assertNull(store.load());
        }
    }

    @Test
    @DisplayName("the offset survives a round trip")
    void saveAndLoad() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();
            BinlogOffset offset = new BinlogOffset("mysql-bin.000007", 45678L, "uuid:1-10", 1700000000000L);
            store.save(offset);

            BinlogOffset loaded = store.load();
            assertNotNull(loaded);
            assertEquals("mysql-bin.000007", loaded.getFile());
            assertEquals(45678L, loaded.getPosition());
            assertEquals("uuid:1-10", loaded.getGtid());
            assertEquals(1700000000000L, loaded.getEventTs());
        }
    }

    @Test
    @DisplayName("every term gets its own epoch")
    void beginTermBumpsTheEpoch() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            assertEquals(1L, store.beginTerm());
            assertEquals(2L, store.beginTerm());
            assertEquals(3L, store.beginTerm());
            assertEquals(3L, store.epoch());
        }
    }

    @Test
    @DisplayName("the term that is stored is visible to the other replicas")
    void theStoredTermIsVisibleToTheOtherReplicas() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            // no term has been started yet
            assertEquals(0L, store.currentEpoch());
            assertEquals(1L, store.beginTerm());
            assertEquals(1L, store.currentEpoch());

            // the other replica of the same source sees the term that is stored
            try (ZkOffsetStore standby = store()) {
                assertEquals(1L, standby.currentEpoch(), "the standby does not see the term of the leader");
                assertEquals(2L, standby.beginTerm());
                assertEquals(2L, standby.currentEpoch());
            }
            assertEquals(2L, store.currentEpoch(), "the leader does not see the term that took over");
        }
    }

    @Test
    @DisplayName("the offset survives the start of a new term")
    void beginTermKeepsTheOffset() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();
            store.save(new BinlogOffset("mysql-bin.000007", 45678L));

            // the new leader takes the term: the position of the previous one has to survive it,
            // otherwise the new leader would start from the current position of the server
            assertEquals(2L, store.beginTerm());

            BinlogOffset loaded = store.load();
            assertNotNull(loaded, "the offset was cleared by the new term");
            assertEquals("mysql-bin.000007", loaded.getFile());
            assertEquals(45678L, loaded.getPosition());
        }
    }

    @Test
    @DisplayName("a leader that has been replaced cannot overwrite the offset")
    void staleEpochIsFenced() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore old = store();
                ZkOffsetStore current = store()) {
            old.beginTerm();
            // the other leader takes over: the epoch moves on
            long newEpoch = current.beginTerm();
            assertEquals(2L, newEpoch);

            OffsetFencedException e = assertThrows(
                    OffsetFencedException.class, () -> old.save(new BinlogOffset("mysql-bin.000009", 999L)));
            assertTrue(e.getMessage().contains("taken over"));

            // the current leader still writes
            current.save(new BinlogOffset("mysql-bin.000009", 999L));
            BinlogOffset loaded = current.load();
            assertNotNull(loaded);
            assertEquals(999L, loaded.getPosition());
        }
    }

    @Test
    @DisplayName("saving before the term has started is a programming error")
    void saveWithoutTerm() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            assertThrows(IllegalStateException.class, () -> store.save(new BinlogOffset("mysql-bin.000001", 100L)));
        }
    }

    @Test
    @DisplayName("the storage is shared between the replicas")
    void isShared() {
        try (ZkOffsetStore store = store()) {
            assertTrue(store.shared());
            assertEquals("zookeeper", store.type());
        }
    }

    @Test
    @DisplayName("a storage that cannot be read fails loudly instead of pretending there is no offset")
    void loadFailsLoudly() {
        ZkOptions unreachable = ZkOptions.from(SpiOptions.of(Map.of(
                "connect",
                "127.0.0.1:1",
                "connection-timeout-ms",
                "500",
                "retry-base-ms",
                "100",
                "retry-max-attempts",
                "1")));
        List<ACL> acl = ZkAcls.of(unreachable);
        try (ZkOffsetStore store = new ZkOffsetStore(ZkClients.create(unreachable, acl), TEST_PATH, SOURCE_ID, acl)) {
            assertThrows(IllegalStateException.class, store::load);
        }
    }

    @Test
    @DisplayName("a payload that cannot be read is not an empty offset")
    void aPayloadThatCannotBeReadIsNotAnEmptyOffset() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");
        writeThePayload("this is not a payload".getBytes(StandardCharsets.UTF_8));

        try (ZkOffsetStore store = store()) {
            OffsetStoreCorruptedException e = assertThrows(OffsetStoreCorruptedException.class, store::load);
            assertTrue(e.getMessage().contains("cannot be read"), e.getMessage());
        }
    }

    @Test
    @DisplayName("a term does not overwrite a payload that cannot be read")
    void aTermDoesNotOverwriteABrokenPayload() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");
        byte[] broken = "this is not a payload".getBytes(StandardCharsets.UTF_8);
        writeThePayload(broken);

        try (ZkOffsetStore store = store()) {
            // the term cannot be started on top of a payload that cannot be read: the bytes of the
            // payload are the evidence of the breakage
            assertThrows(OffsetStoreCorruptedException.class, store::beginTerm);
            assertArrayEquals(broken, readThePayload(), "the broken payload must not be overwritten");
        }
    }

    @Test
    @DisplayName("the payload of a term that has not saved anything is not a broken offset")
    void thePayloadOfATermIsNotABrokenOffset() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            assertNull(store.load(), "the term has not written an offset yet: there is no offset, nothing is broken");
        }
    }

    @Test
    @DisplayName("the broken payload is repaired by the deletion of the node")
    void theBrokenPayloadIsRepairedByTheDeletionOfTheNode() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");
        writeThePayload("this is not a payload".getBytes(StandardCharsets.UTF_8));

        try (ZkOffsetStore store = store()) {
            assertThrows(OffsetStoreCorruptedException.class, store::beginTerm);

            // the operator repairs the node: the capture starts over from the current position of
            // the source, and the term can be started again
            admin.delete().forPath(TEST_PATH);
            store.beginTerm();
            store.save(new BinlogOffset("mysql-bin.000007", 45678L));

            BinlogOffset loaded = store.load();
            assertNotNull(loaded);
            assertEquals(45678L, loaded.getPosition());
        }
    }

    @Test
    @DisplayName("a storage that was reset is not rebuilt with the epoch of the writer")
    void aResetStorageIsNotRebuilt() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore leader = store()) {
            leader.beginTerm();
            leader.save(new BinlogOffset("mysql-bin.000007", 45678L));

            // The node of the offset is gone: the storage has been emptied behind the back of the
            // capture.
            admin.delete().forPath(TEST_PATH);

            // The term does not rebuild the node with the epoch of the writer: the capture does not
            // know where it is, so it says what has to be repaired.
            assertThrows(OffsetStoreResetException.class, leader::beginTerm);
            // The write of the offset is refused as well.
            assertThrows(
                    OffsetStoreResetException.class, () -> leader.save(new BinlogOffset("mysql-bin.000007", 50000L)));
            // The node of the offset is still gone: it was not rebuilt.
            assertThrows(
                    org.apache.zookeeper.KeeperException.NoNodeException.class,
                    () -> admin.getData().forPath(TEST_PATH));
        }
    }

    @Test
    @DisplayName("an offset that is restored does not give the write right back")
    void aRestoredOffsetDoesNotGiveTheWriteRightBack() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore leader = store();
                ZkOffsetStore standby = store()) {
            leader.beginTerm();
            leader.save(new BinlogOffset("mysql-bin.000007", 45678L));

            // another replica takes over: the token moves on
            assertEquals(2L, standby.beginTerm());

            // The operator restores the node of the offset from a backup: the epoch of the payload
            // goes back to the epoch of the leader that was replaced.
            writeThePayload(payloadWithEpoch(1L));

            // The leader that was replaced cannot write any more: the token of the leadership lives
            // in a znode of its own, and the restore of the offset does not move it.
            assertThrows(OffsetFencedException.class, () -> leader.save(new BinlogOffset("mysql-bin.000007", 50000L)));

            // The real leader writes.
            standby.save(new BinlogOffset("mysql-bin.000007", 60000L));
            BinlogOffset loaded = standby.load();
            assertNotNull(loaded);
            assertEquals(60000L, loaded.getPosition());
        }
    }

    @Test
    @DisplayName("a leader that does not hold the lock anymore cannot take a term")
    void aLeaderThatDoesNotHoldTheLockCannotTakeATerm() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector old = elector();
                ZkLeaderElector current = elector();
                ZkOffsetStore store = store()) {
            assertTrue(old.tryAcquire(), "the leadership was not taken");
            LeadershipLock held = old.lock();

            // the term is taken while the lock is held
            assertEquals(1L, store.beginTerm(held));

            // The session of the leader expires: its candidate node is gone, but the process does
            // not know it yet. Another candidate takes the lock over.
            admin.delete().forPath(held.key());
            assertTrue(current.tryAcquire(), "the lock was not taken over");
            assertEquals(2L, store.beginTerm(current.lock()));

            // The leader that was replaced tries to take a term: it does not hold the lock any
            // more, so the token of the term may not move. It would fence the leader that
            // replaced it out.
            OffsetFencedException e = assertThrows(OffsetFencedException.class, () -> store.beginTerm(held));
            assertTrue(e.getMessage().contains("not held anymore"), e.getMessage());

            // The token of the term did not move: the leader that holds the leadership keeps it.
            assertEquals(2L, theTokenOfTheTerm());
        }
    }

    @Test
    @DisplayName("two candidates that take over at the same time do not share the epoch")
    void twoCandidatesThatTakeOverAtTheSameTimeDoNotShareTheEpoch() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector old = elector();
                ZkLeaderElector current = elector();
                ZkOffsetStore storeOfTheOldLeader = store();
                ZkOffsetStore storeOfTheNewLeader = store()) {
            assertTrue(old.tryAcquire(), "the leadership was not taken");
            LeadershipLock held = old.lock();

            // the term is taken while the lock is held
            assertEquals(1L, storeOfTheOldLeader.beginTerm(held));

            // The session of the leader expires: its candidate node is gone, but the process does
            // not know it yet. Another candidate takes the leadership over.
            admin.delete().forPath(held.key());
            assertTrue(current.tryAcquire(), "the leadership was not taken over");
            LeadershipLock theLockOfTheNewLeader = current.lock();

            // The two candidates try to take a term at the same time. The one that does not hold
            // the lock anymore may not move the token of the term: it would fence the leader that
            // replaced it out.
            CountDownLatch start = new CountDownLatch(1);
            ExecutorService workers = Executors.newFixedThreadPool(2);
            try {
                Future<Long> theNewLeader = workers.submit(() -> {
                    start.await();
                    return storeOfTheNewLeader.beginTerm(theLockOfTheNewLeader);
                });
                Future<Long> theFencedOne = workers.submit(() -> {
                    start.await();
                    try {
                        return storeOfTheOldLeader.beginTerm(held);
                    } catch (OffsetFencedException e) {
                        return -1L;
                    }
                });
                start.countDown();

                assertEquals(2L, theNewLeader.get(30, TimeUnit.SECONDS).longValue(), "the new leader took no term");
                assertEquals(
                        -1L,
                        theFencedOne.get(30, TimeUnit.SECONDS).longValue(),
                        "the leader that was replaced took a term");
            } finally {
                workers.shutdownNow();
            }

            // The token of the term belongs to the new leader: the candidate that was fenced out
            // did not push it above the one of the leader that replaced it.
            assertEquals(2L, theTokenOfTheTerm());
            assertEquals(2L, storeOfTheNewLeader.epoch());
            assertEquals(1L, storeOfTheOldLeader.epoch(), "the leader that was replaced took a term");

            // The real leader is not fenced out: it still writes the offset.
            storeOfTheNewLeader.save(new BinlogOffset("mysql-bin.000009", 999L));
            BinlogOffset loaded = storeOfTheNewLeader.load();
            assertNotNull(loaded);
            assertEquals(999L, loaded.getPosition());
        }
    }

    /**
     * @return the token of the term that is stored right now
     */
    private static long theTokenOfTheTerm() {
        try {
            byte[] data = admin.getData().forPath(termPath());
            return Long.parseLong(new String(data, StandardCharsets.UTF_8).trim());
        } catch (Exception e) {
            throw new IllegalStateException("failed to read the token of the term: " + e.getMessage(), e);
        }
    }

    /**
     * Builds the payload of an offset, the way the storage writes it.
     *
     * @param epoch the epoch of the term that wrote the offset
     * @return the bytes of the payload
     */
    private static byte[] payloadWithEpoch(long epoch) {
        return ("{\"epoch\":" + epoch
                        + ",\"file\":\"mysql-bin.000007\",\"position\":45678,\"gtid\":\"\",\"eventTs\":0}")
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Writes a payload into the node of the offset, as if something else had written it.
     *
     * @param payload the bytes of the payload
     */
    private static void writeThePayload(byte[] payload) {
        try {
            try {
                admin.create().creatingParentsIfNeeded().forPath(TEST_PATH, payload);
            } catch (org.apache.zookeeper.KeeperException.NodeExistsException e) {
                admin.setData().forPath(TEST_PATH, payload);
            }
        } catch (Exception e) {
            throw new IllegalStateException("failed to write the payload of the offset: " + e.getMessage(), e);
        }
    }

    /**
     * @return the bytes of the payload of the node of the offset
     */
    private static byte[] readThePayload() {
        try {
            return admin.getData().forPath(TEST_PATH);
        } catch (Exception e) {
            throw new IllegalStateException("failed to read the payload of the offset: " + e.getMessage(), e);
        }
    }
}
