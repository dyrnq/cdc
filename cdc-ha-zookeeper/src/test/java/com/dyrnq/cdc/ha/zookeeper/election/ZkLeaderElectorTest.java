package com.dyrnq.cdc.ha.zookeeper.election;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of {@link ZkLeaderElector}, the leader election of ZooKeeper.
 *
 * <p>They need a real ZooKeeper; when the local one is unavailable the tests are skipped.
 */
class ZkLeaderElectorTest {

    private static final String CONNECT = "127.0.0.1:2181";

    private static final String SOURCE_ID = "ha-test:3306";

    /**
     * A path of its own, so that the test does not compete with a running capture.
     */
    private static final String TEST_PATH = "/cdc-test/election/ha-test:3306";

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
    void removeTheCandidates() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");
        try {
            admin.delete().deletingChildrenIfNeeded().forPath(TEST_PATH);
        } catch (org.apache.zookeeper.KeeperException.NoNodeException e) {
            // there was nothing to remove
        }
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

    private static ZkLeaderElector elector() {
        ZkOptions options = ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT)));
        List<ACL> acl = ZkAcls.of(options);
        return new ZkLeaderElector(ZkClients.create(options, acl), TEST_PATH, SOURCE_ID, acl);
    }

    @Test
    @DisplayName("the candidate that joined first is the leader")
    void theFirstCandidateWins() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector first = elector();
                ZkLeaderElector second = elector()) {
            assertTrue(first.tryAcquire(), "the first candidate did not win");
            assertFalse(second.tryAcquire(), "the second candidate won as well");
            assertTrue(first.isLeader());
            assertFalse(second.isLeader());
            assertEquals("zookeeper", first.type());
        }
    }

    @Test
    @DisplayName("a released leadership is taken over by the standby")
    void releaseHandsTheLeadershipOver() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector leader = elector();
                ZkLeaderElector standby = elector()) {
            assertTrue(leader.tryAcquire());
            assertFalse(standby.tryAcquire());

            leader.release();
            assertFalse(leader.isLeader());

            assertTrue(standby.tryAcquire(), "the standby did not take over");
            assertTrue(standby.isLeader());
        }
    }

    @Test
    @DisplayName("the candidate node is ephemeral: it disappears with the session")
    void theCandidateNodeIsEphemeral() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        ZkLeaderElector leader = elector();
        ZkLeaderElector standby = elector();
        try {
            assertTrue(leader.tryAcquire());
            assertFalse(standby.tryAcquire());

            List<String> candidates = admin.getChildren().forPath(TEST_PATH);
            assertEquals(2, candidates.size(), "the candidates did not register themselves");

            // closing the client closes the session, so the ephemeral node is gone at once
            leader.close();

            List<String> afterClose = admin.getChildren().forPath(TEST_PATH);
            assertEquals(1, afterClose.size(), "the ephemeral node of the closed candidate is still there");
            assertTrue(standby.tryAcquire(), "the standby did not take over");
        } finally {
            leader.close();
            standby.close();
        }
    }

    @Test
    @DisplayName("a leader that lost its session does not keep the leadership")
    void verifyDetectsTheLoss() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector leader = elector()) {
            assertTrue(leader.tryAcquire());
            assertTrue(leader.verify());
            // the node is gone (the session expired): the leadership is lost
            leader.release();
            assertFalse(leader.verify());
        }
    }

    @Test
    @DisplayName("the change of the candidates is told to the listener")
    void theChangeOfTheCandidatesIsTold() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        CountDownLatch told = new CountDownLatch(1);
        AtomicReference<String> reason = new AtomicReference<>();
        try (ZkLeaderElector leader = elector();
                ZkLeaderElector standby = elector()) {
            assertTrue(leader.tryAcquire());
            assertFalse(standby.tryAcquire());
            assertTrue(
                    standby.addListener(r -> {
                        reason.set(r);
                        told.countDown();
                    }),
                    "the backend does not tell the changes of the election");

            // the leader gives the leadership back: the candidates of the election change
            leader.release();

            assertTrue(told.await(30, TimeUnit.SECONDS), "the listener was not told that the candidates changed");
            assertTrue(reason.get().contains("candidates"), "the reason has to tell what changed: " + reason.get());
        }
    }
}
