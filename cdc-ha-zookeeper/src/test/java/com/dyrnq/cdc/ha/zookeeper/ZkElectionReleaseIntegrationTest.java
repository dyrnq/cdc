package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.zookeeper.election.ZkLeaderElector;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the release of the leadership of the election.
 *
 * <p>They need a real ZooKeeper; when the local one is unavailable the tests are skipped.
 */
class ZkElectionReleaseIntegrationTest {

    private static final String CONNECT = "127.0.0.1:2181";

    /**
     * A path of its own, so that the test does not touch the nodes of a running capture.
     */
    private static final String ROOT = "/cdc-test-election-release";

    private static final String ELECTION_PATH = ROOT + "/election";

    private static final String SOURCE_ID = "ha-test:3306";

    private static CuratorFramework admin;

    @BeforeAll
    static void setUp() {
        try {
            admin = ZkClients.create(ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT))));
            if (!admin.blockUntilConnected(5, TimeUnit.SECONDS)) {
                admin = null;
                return;
            }
        } catch (Exception e) {
            admin = null;
            return;
        }
        try {
            // the path is empty: the nodes of a run that was killed are gone
            admin.delete().deletingChildrenIfNeeded().forPath(ROOT);
        } catch (Exception ignored) {
            // the path is not there: there is nothing to clean
        }
    }

    @AfterAll
    static void tearDown() {
        if (admin != null) {
            try {
                admin.delete().deletingChildrenIfNeeded().forPath(ROOT);
            } catch (Exception ignored) {
                // the cleanup of the test, a failure does not matter
            }
            admin.close();
            admin = null;
        }
    }

    @Test
    @DisplayName("a release that fails keeps the node of the candidate: the election is not blocked")
    void aFailedReleaseKeepsTheNode() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        ZkOptions options = ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT)));
        try (CuratorFramework client = ZkClients.create(options)) {
            CuratorFramework refused = aClientThatRefusesToDelete(client);
            try (ZkLeaderElector elector = new ZkLeaderElector(refused, ELECTION_PATH, SOURCE_ID, ZkAcls.of(options))) {

                assertTrue(elector.tryAcquire(), "the candidate did not win the election");

                // the ensemble refuses the delete of the node: the release fails
                elector.release();
                assertFalse(elector.isLeader(), "the leadership was not given back");

                // The node of the candidate is still there, and it belongs to this process: the
                // process finds it again and takes the leadership back. The candidates that wait
                // are not blocked by a node that nobody owns.
                assertTrue(elector.tryAcquire(), "the candidate could not take the election back");
                List<String> candidates = client.getChildren().forPath(ELECTION_PATH);
                assertEquals(
                        1,
                        candidates.size(),
                        "the election holds more than one candidate, the node of the release that failed is lost: "
                                + candidates);
            }
        }
    }

    /**
     * @param client the client of the ensemble
     * @return a client that refuses to delete anything, as an ensemble that refuses it would
     */
    private static CuratorFramework aClientThatRefusesToDelete(CuratorFramework client) {
        return (CuratorFramework) Proxy.newProxyInstance(
                CuratorFramework.class.getClassLoader(),
                new Class<?>[] {CuratorFramework.class},
                (proxy, method, args) -> {
                    if ("delete".equals(method.getName())) {
                        throw new IllegalStateException(
                                "the ensemble refuses the delete of the node",
                                KeeperException.create(KeeperException.Code.NOAUTH, ELECTION_PATH));
                    }
                    try {
                        return method.invoke(client, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
