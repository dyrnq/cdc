package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.curator.framework.CuratorFramework;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.zookeeper.election.ZkLeaderElector;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the watch of the candidates of the election.
 *
 * <p>They need a real ZooKeeper; when the local one is unavailable the tests are skipped.
 */
class ZkElectionWatchIntegrationTest {

    private static final String CONNECT = "127.0.0.1:2181";

    /**
     * A path of its own, so that the test does not touch the nodes of a running capture.
     */
    private static final String ROOT = "/cdc-test-election-watch";

    private static final String ELECTION_PATH = ROOT + "/election";

    private static final String SOURCE_ID = "ha-test:3306";

    /**
     * The number of times the candidates are read between the two changes of the election.
     */
    private static final int READS = 10;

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
    @DisplayName("a change of the candidates is told once, however many times they are read")
    void aChangeIsToldOnce() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        ZkOptions options = ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT)));
        try (CuratorFramework client = ZkClients.create(options);
                ZkLeaderElector elector = new ZkLeaderElector(client, ELECTION_PATH, SOURCE_ID, ZkAcls.of(options))) {

            AtomicInteger notifications = new AtomicInteger();
            elector.addListener(reason -> notifications.incrementAndGet());

            // the candidate of this process joins the election: the watch of the candidates fires
            assertTrue(elector.tryAcquire(), "the candidate did not win the election");
            assertTrue(waitForTheNotification(notifications), "the change of the candidates was not told");
            // the notification of the first change is done with: only the next one is counted
            notifications.set(0);

            // the candidates are read again and again: every read arms the watch again
            for (int i = 0; i < READS; i++) {
                assertTrue(elector.tryAcquire(), "the candidate did not keep the election");
            }

            // another candidate joins: the change is told once, not once per read
            admin.create().forPath(ELECTION_PATH + "/c-0000000001");
            assertTrue(waitForTheNotification(notifications), "the change of the candidates was not told");
            // the notifications that would come late are waited for
            Thread.sleep(1000L);
            assertEquals(
                    1,
                    notifications.get(),
                    "the change of the candidates was told " + notifications.get() + " times for " + READS + " reads");
        }
    }

    /**
     * Waits for the notification of a change of the candidates.
     *
     * @param notifications the number of the notifications that were told
     * @return whether the notification came
     */
    private static boolean waitForTheNotification(AtomicInteger notifications) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10000L;
        while (notifications.get() == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20L);
        }
        return notifications.get() > 0;
    }
}
