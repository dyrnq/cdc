package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.zookeeper.election.ZkLeaderElector;
import com.dyrnq.cdc.ha.zookeeper.offset.ZkOffsetStore;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the protection of the nodes of the ZooKeeper backend.
 *
 * <p>They need a real ZooKeeper; when the local one is unavailable the tests are skipped.
 *
 * <p>The provider of the digest scheme is built into ZooKeeper since 3.5 and it is enabled by
 * default, so the local ensemble does not have to be configured for them.
 */
class ZkAclIntegrationTest {

    private static final String CONNECT = "127.0.0.1:2181";

    private static final String USER = "cdc-test";

    private static final String PASSWORD = "cdc-test-secret";

    /**
     * A path of its own, so that the test does not touch the nodes of a running capture.
     */
    private static final String ROOT = "/cdc-test-acl";

    private static final String OFFSET_PATH = ROOT + "/ha-test:3306/offset";

    private static final String ELECTION_PATH = ROOT + "/election/ha-test:3306";

    private static final String SOURCE_ID = "ha-test:3306";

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

    @AfterAll
    static void tearDown() {
        if (admin != null) {
            admin.close();
            admin = null;
        }
        // the nodes are protected: only the client of the credential can delete them
        try (CuratorFramework owner = owner()) {
            owner.delete().deletingChildrenIfNeeded().forPath(ROOT);
        } catch (Exception ignored) {
            // test environment cleanup, a failure does not matter
        }
    }

    /**
     * @return a client that proves the credential of the backend
     */
    private static CuratorFramework owner() {
        return client(USER, PASSWORD);
    }

    /**
     * @param username the name of the user
     * @param password the password of the user
     * @return a client with that credential
     */
    private static CuratorFramework client(String username, String password) {
        ZkOptions options =
                ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT, "username", username, "auth", password)));
        List<ACL> acl = ZkAcls.of(options);
        return ZkClients.create(options, acl);
    }

    /**
     * @return the store of the offset, protected by the credential
     */
    private static ZkOffsetStore store() {
        ZkOptions options =
                ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT, "username", USER, "auth", PASSWORD)));
        List<ACL> acl = ZkAcls.of(options);
        return new ZkOffsetStore(ZkClients.create(options, acl), OFFSET_PATH, SOURCE_ID, acl);
    }

    /**
     * @return the election, protected by the credential
     */
    private static ZkLeaderElector elector() {
        ZkOptions options =
                ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT, "username", USER, "auth", PASSWORD)));
        List<ACL> acl = ZkAcls.of(options);
        return new ZkLeaderElector(ZkClients.create(options, acl), ELECTION_PATH, SOURCE_ID, acl);
    }

    @Test
    @DisplayName("the node of the offset belongs to the user of the credential")
    void theNodeIsProtected() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            try (CuratorFramework owner = owner()) {
                List<ACL> acl = owner.getACL().forPath(OFFSET_PATH);
                assertEquals(1, acl.size(), "the node holds more than one entry: " + acl);
                assertEquals("digest", acl.get(0).getId().getScheme());
                assertTrue(
                        acl.get(0).getId().getId().startsWith(USER + ":"),
                        "the node does not belong to the user of the credential: " + acl.get(0));
                assertEquals(ZooDefs.Perms.ALL, acl.get(0).getPerms());
            }
        }
    }

    @Test
    @DisplayName("the identity of the term belongs to the user of the credential")
    void theIdentityOfTheTermIsProtected() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            try (CuratorFramework owner = owner()) {
                String term = ZkPaths.termPath(OFFSET_PATH);
                List<String> children = owner.getChildren().forPath(term);
                assertEquals(1, children.size(), "the identity of the term is not there: " + children);
                List<ACL> acl = owner.getACL().forPath(term + "/" + children.get(0));
                assertEquals(1, acl.size(), "the node holds more than one entry: " + acl);
                assertEquals("digest", acl.get(0).getId().getScheme());
                assertTrue(
                        acl.get(0).getId().getId().startsWith(USER + ":"),
                        "the identity of the term does not belong to the user of the credential: " + acl.get(0));
                assertEquals(ZooDefs.Perms.ALL, acl.get(0).getPerms());
            }
        }
    }

    @Test
    @DisplayName("the parents of the node are protected as well")
    void theParentsAreProtected() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            try (CuratorFramework owner = owner()) {
                for (String parent : List.of(ROOT, ROOT + "/" + SOURCE_ID)) {
                    List<ACL> acl = owner.getACL().forPath(parent);
                    assertTrue(
                            acl.stream()
                                    .noneMatch(entry ->
                                            "world".equals(entry.getId().getScheme())),
                            "the parent " + parent + " is open to everyone: " + acl);
                }
            }
        }
    }

    @Test
    @DisplayName("a client without the credential cannot read the offset")
    void anAnonymousClientIsRefused() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            ZkOptions anonymous = ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT)));
            try (CuratorFramework client = ZkClients.create(anonymous, ZkAcls.of(anonymous))) {
                assertThrows(
                        KeeperException.NoAuthException.class,
                        () -> client.getData().forPath(OFFSET_PATH));
            }
        }
    }

    @Test
    @DisplayName("a client with another credential cannot read the offset")
    void anotherCredentialIsRefused() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkOffsetStore store = store()) {
            store.beginTerm();

            try (CuratorFramework other = client(USER, "another-secret")) {
                assertThrows(
                        KeeperException.NoAuthException.class,
                        () -> other.getData().forPath(OFFSET_PATH));
            }
        }
    }

    @Test
    @DisplayName("the nodes of the election are protected too")
    void theElectionIsProtected() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        try (ZkLeaderElector elector = elector()) {
            assertTrue(elector.tryAcquire(), "the candidate did not win the election");

            try (CuratorFramework owner = owner()) {
                List<ACL> acl = owner.getACL().forPath(ELECTION_PATH);
                assertEquals(1, acl.size(), "the node holds more than one entry: " + acl);
                assertEquals("digest", acl.get(0).getId().getScheme());
                assertTrue(
                        acl.get(0).getId().getId().startsWith(USER + ":"),
                        "the node does not belong to the user of the credential: " + acl.get(0));
            }
        }
    }

    @Test
    @DisplayName("the backend refuses to work when the ensemble cannot bind the nodes")
    void anUnauthenticatedClientIsRefused() {
        Assumptions.assumeTrue(admin != null, "the local ZooKeeper is unavailable, skipping");

        // The ACL names the "auth" identity but the client did not authenticate: the ensemble
        // refuses to create the node. The backend reports the failure instead of creating a node
        // that anybody can read.
        ZkOptions options = ZkOptions.from(SpiOptions.of(Map.of("connect", CONNECT, "acl", "auth:" + USER + ":cdrwa")));
        List<ACL> acl = ZkAcls.of(options);
        String path = ROOT + "/refused/offset";
        try (ZkOffsetStore store = new ZkOffsetStore(ZkClients.create(options, acl), path, SOURCE_ID, acl)) {
            ZkAclException e = assertThrows(ZkAclException.class, store::beginTerm);
            assertTrue(
                    e.getMessage().contains("did not authenticate"),
                    "the message does not explain the failure: " + e.getMessage());
        }
    }
}
