package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the TLS of the connection to the ensemble.
 *
 * <p>They need an ensemble that listens on a secure port. Such an ensemble is not part of the
 * default environment, so the tests are opt-in: they are skipped unless the system property
 * {@code cdc.zk.tls.connect} points at the secure port:
 *
 * <pre>
 * mvn test -Dcdc.zk.tls.connect=127.0.0.1:2182 -Dcdc.zk.tls.ca=/path/ca.pem
 * </pre>
 *
 * <p>The other properties are optional: {@code cdc.zk.tls.cert} and {@code cdc.zk.tls.key} are the
 * certificate and the private key of the client, for a mutual TLS; {@code cdc.zk.tls.username} and
 * {@code cdc.zk.tls.auth} are the credential of the digest authentication.
 */
class ZkTlsIntegrationTest {

    /**
     * The connection string of the secure port; the tests are skipped without it.
     */
    private static final String CONNECT = System.getProperty("cdc.zk.tls.connect", "");

    /**
     * The PEM file of the certificate of the authority.
     */
    private static final String CA = System.getProperty("cdc.zk.tls.ca", "");

    /**
     * The PEM file of the certificate of the client, for a mutual TLS.
     */
    private static final String CERT = System.getProperty("cdc.zk.tls.cert", "");

    /**
     * The PEM file of the private key of the client.
     */
    private static final String KEY = System.getProperty("cdc.zk.tls.key", "");

    /**
     * The name of the user of the digest authentication.
     */
    private static final String USERNAME = System.getProperty("cdc.zk.tls.username", "");

    /**
     * The password of the user of the digest authentication.
     */
    private static final String PASSWORD = System.getProperty("cdc.zk.tls.auth", "");

    /**
     * A path of its own, so that the test does not touch the nodes of a running capture.
     */
    private static final String ROOT = "/cdc-test-tls";

    /**
     * Whether the ensemble that is configured is reachable.
     */
    private static boolean reachable;

    @BeforeAll
    static void setUp() {
        if (CONNECT.isBlank()) {
            return;
        }
        try (CuratorFramework client = ZkClients.create(options(false))) {
            reachable = client.blockUntilConnected(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            reachable = false;
        }
    }

    /**
     * @param withCredential whether the credential of the digest authentication is used
     * @return the options of the backend
     */
    private static ZkOptions options(boolean withCredential) {
        Map<String, String> map = new LinkedHashMap<>();
        map.put("connect", CONNECT);
        map.put("tls", "true");
        map.put("tls-ca-file", CA);
        if (!CERT.isBlank()) {
            map.put("tls-cert-file", CERT);
            map.put("tls-key-file", KEY);
        }
        if (withCredential && !USERNAME.isBlank()) {
            map.put("username", USERNAME);
            map.put("auth", PASSWORD);
        }
        return ZkOptions.from(SpiOptions.of(map));
    }

    @Test
    @DisplayName("the client talks to the ensemble over TLS")
    void theClientTalksOverTls() throws Exception {
        Assumptions.assumeTrue(reachable, "the secure port of the ensemble is unavailable, skipping");

        String path = ROOT + "/tls-" + System.currentTimeMillis();
        try (CuratorFramework client = ZkClients.create(options(false))) {
            client.create()
                    .creatingParentsIfNeeded()
                    .forPath(path, "hello".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertEquals("hello", new String(client.getData().forPath(path), java.nio.charset.StandardCharsets.UTF_8));
            client.delete().deletingChildrenIfNeeded().forPath(ROOT);
        }
    }

    @Test
    @DisplayName("the protection of the nodes holds over TLS")
    void theProtectionHoldsOverTls() throws Exception {
        Assumptions.assumeTrue(reachable, "the secure port of the ensemble is unavailable, skipping");
        Assumptions.assumeTrue(!USERNAME.isBlank(), "no credential is configured, skipping");

        String path = ROOT + "/protected-" + System.currentTimeMillis();
        try (CuratorFramework owner = ZkClients.create(options(true))) {
            owner.create().creatingParentsIfNeeded().forPath(path, new byte[0]);

            List<ACL> acl = owner.getACL().forPath(path);
            assertEquals(1, acl.size(), "the node holds more than one entry: " + acl);
            assertEquals("digest", acl.get(0).getId().getScheme());
            assertTrue(
                    acl.get(0).getId().getId().startsWith(USERNAME + ":"),
                    "the node does not belong to the user of the credential: " + acl.get(0));

            // a client without the credential is refused, even over TLS
            try (CuratorFramework anonymous = ZkClients.create(options(false))) {
                assertThrows(
                        KeeperException.NoAuthException.class,
                        () -> anonymous.getData().forPath(path));
            }

            owner.delete().deletingChildrenIfNeeded().forPath(ROOT);
        }
    }
}
