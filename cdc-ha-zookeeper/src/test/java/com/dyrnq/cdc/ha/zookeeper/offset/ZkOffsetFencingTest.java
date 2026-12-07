package com.dyrnq.cdc.ha.zookeeper.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.ha.zookeeper.EmbeddedZooKeeper;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.ha.zookeeper.ZkClients;
import com.dyrnq.cdc.ha.zookeeper.ZkOptions;
import com.dyrnq.cdc.ha.zookeeper.ZkPaths;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;

/**
 * Tests of the fencing of the offset of a source that lives in ZooKeeper.
 *
 * <p>The condition of the write of the offset is the version of the data of the znode of the
 * token, and that version can be reused: the version of the data of a znode that was deleted and
 * created again starts over at zero. A leader that was replaced would pass the check again and
 * would overwrite the offset of the leader that replaced it. Every term therefore has an
 * identity of its own, a token that is not reused, and the identity is checked in the same
 * transaction as the write of the offset.
 *
 * <p>They run against an ensemble that runs in the test, so they run everywhere.
 */
class ZkOffsetFencingTest {

    /**
     * The identity of the source of the tests.
     */
    private static final String SOURCE_ID = "fencing-test:3306";

    /**
     * The path of the znode of the offset, a path of its own so that the test does not touch the
     * offset of a running capture.
     */
    private static final String TEST_PATH = "/cdc-fencing-test/" + SOURCE_ID + "/offset";

    /**
     * The ensemble of the tests.
     */
    private EmbeddedZooKeeper ensemble;

    /**
     * The client that plays the part of the operator.
     */
    private CuratorFramework admin;

    @BeforeEach
    void startTheEnsemble(@TempDir File directory) throws Exception {
        ensemble = EmbeddedZooKeeper.start(directory);
        ZkOptions options = options();
        admin = ZkClients.create(options, ZkAcls.of(options));
    }

    @AfterEach
    void stopTheEnsemble() {
        if (admin != null) {
            admin.close();
            admin = null;
        }
        if (ensemble != null) {
            ensemble.close();
            ensemble = null;
        }
    }

    @Test
    @DisplayName("a term node that is deleted and recreated does not give the write right back")
    void aTermNodeThatIsDeletedAndRecreatedDoesNotGiveTheWriteRightBack() throws Exception {
        try (ZkOffsetStore old = store();
                ZkOffsetStore current = store()) {
            assertEquals(1L, old.beginTerm());
            old.save(new BinlogOffset("mysql-bin.000007", 100L));

            // The node of the token is deleted and created again: the version of its data starts
            // over at zero, so the version alone cannot tell the old leader from the new one.
            admin.delete().deletingChildrenIfNeeded().forPath(termPath());

            // The new leader takes the term. The epoch goes on where the offset left it.
            assertEquals(2L, current.beginTerm());
            current.save(new BinlogOffset("mysql-bin.000007", 200L));

            // The leader that was replaced cannot write any more.
            OffsetFencedException e = assertThrows(
                    OffsetFencedException.class, () -> old.save(new BinlogOffset("mysql-bin.000007", 999L)));
            assertTrue(e.getMessage().contains("taken over"), e.getMessage());

            // The offset of the new leader is not overwritten.
            BinlogOffset loaded = current.load();
            assertNotNull(loaded, "the offset of the new leader is gone");
            assertEquals(200L, loaded.getPosition(), "the offset of the new leader was overwritten");
        }
    }

    @Test
    @DisplayName("the term has an identity of its own")
    void theTermHasAnIdentityOfItsOwn() throws Exception {
        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            List<String> children = admin.getChildren().forPath(termPath());
            assertEquals(1, children.size(), "the identity of the term is not there: " + children);
            assertTrue(
                    children.get(0).startsWith("id-"),
                    "the identity of the term is not named after a token: " + children);

            // The identity holds the epoch of the term.
            byte[] data = admin.getData().forPath(termPath() + "/" + children.get(0));
            assertEquals("1", new String(data, StandardCharsets.UTF_8).trim());
        }
    }

    @Test
    @DisplayName("the identity of the term that came before is removed when a term is taken")
    void theIdentityOfTheTermThatCameBeforeIsRemovedWhenATermIsTaken() throws Exception {
        try (ZkOffsetStore first = store();
                ZkOffsetStore second = store()) {
            first.beginTerm();
            List<String> before = admin.getChildren().forPath(termPath());
            assertEquals(1, before.size(), "the identity of the first term is not there: " + before);

            second.beginTerm();
            List<String> after = admin.getChildren().forPath(termPath());
            assertEquals(1, after.size(), "the identities of the terms piled up: " + after);
            assertTrue(!after.get(0).equals(before.get(0)), "the identity of the term was reused");
        }
    }

    @Test
    @DisplayName("a term that the previous version took is taken over")
    void aTermThatThePreviousVersionTookIsTakenOver() throws Exception {
        // The node of the token holds the epoch, and it has no identity: the previous version of
        // the capture did not write one. The epoch of the offset is the one of that version.
        admin.create().creatingParentsIfNeeded().forPath(termPath(), "1".getBytes(StandardCharsets.UTF_8));
        writeThePayload("{\"epoch\":1,\"file\":\"mysql-bin.000007\",\"position\":45678,\"gtid\":\"\",\"eventTs\":0}");

        try (ZkOffsetStore store = store()) {
            // The term goes on where the previous version left it: the epoch does not go back.
            assertEquals(2L, store.beginTerm());
            store.save(new BinlogOffset("mysql-bin.000007", 45678L));

            BinlogOffset loaded = store.load();
            assertNotNull(loaded);
            assertEquals(45678L, loaded.getPosition());
            assertTrue(!admin.getChildren().forPath(termPath()).isEmpty(), "the identity of the term was not written");
        }
    }

    @Test
    @DisplayName("the leader that holds the term writes")
    void theLeaderThatHoldsTheTermWrites() throws Exception {
        try (ZkOffsetStore store = store()) {
            assertEquals(1L, store.beginTerm());
            store.save(new BinlogOffset("mysql-bin.000007", 45678L));

            BinlogOffset loaded = store.load();
            assertNotNull(loaded);
            assertEquals(45678L, loaded.getPosition());
        }
    }

    /**
     * @return a store of the tests, with a client of its own
     */
    private ZkOffsetStore store() {
        ZkOptions options = options();
        List<ACL> acl = ZkAcls.of(options);
        return new ZkOffsetStore(ZkClients.create(options, acl), TEST_PATH, SOURCE_ID, acl, options.connect());
    }

    /**
     * @return the options of the backend, the ones of the tests
     */
    private ZkOptions options() {
        return ZkOptions.from(SpiOptions.of(Map.of("connect", ensemble.connect())));
    }

    /**
     * @return the path of the znode that holds the token of the leadership
     */
    private static String termPath() {
        return ZkPaths.termPath(TEST_PATH);
    }

    /**
     * Writes a payload into the node of the offset, as if something else had written it.
     *
     * @param payload the bytes of the payload
     */
    private void writeThePayload(String payload) {
        try {
            admin.create().creatingParentsIfNeeded().forPath(TEST_PATH, payload.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("failed to write the payload of the offset: " + e.getMessage(), e);
        }
    }
}
