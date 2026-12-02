package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of {@link ZkOptions}, the options of the ZooKeeper implementations.
 */
class ZkOptionsTest {

    private static SpiOptions options(String... keyValues) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return SpiOptions.of(map);
    }

    @Test
    @DisplayName("the defaults point at the local ensemble")
    void defaults() {
        ZkOptions o = ZkOptions.from(options());
        assertEquals("127.0.0.1:2181", o.connect());
        assertEquals(10_000, o.sessionTimeoutMs());
        assertEquals(5_000, o.connectionTimeoutMs());
        assertEquals(1_000, o.retryBaseMs());
        assertEquals(5, o.retryMaxAttempts());
    }

    @Test
    @DisplayName("the options of the namespace are read verbatim")
    void readsTheOptions() {
        ZkOptions o = ZkOptions.from(options(
                "connect", "zk1:2181,zk2:2181",
                "session-timeout-ms", "15000",
                "connection-timeout-ms", "3000",
                "retry-base-ms", "500",
                "retry-max-attempts", "9"));
        assertEquals("zk1:2181,zk2:2181", o.connect());
        assertEquals(15_000, o.sessionTimeoutMs());
        assertEquals(3_000, o.connectionTimeoutMs());
        assertEquals(500, o.retryBaseMs());
        assertEquals(9, o.retryMaxAttempts());
    }

    @Test
    @DisplayName("a missing option falls back to the default")
    void missingOption() {
        ZkOptions o = ZkOptions.from(options("connect", "zk1:2181"));
        assertEquals("zk1:2181", o.connect());
        assertEquals(10_000, o.sessionTimeoutMs());
    }

    @Test
    @DisplayName("a value that is not a number is rejected")
    void invalidNumber() {
        assertThrows(IllegalArgumentException.class, () -> ZkOptions.from(options("session-timeout-ms", "soon")));
    }

    @Test
    @DisplayName("a value that is not positive is rejected")
    void notPositive() {
        assertThrows(IllegalArgumentException.class, () -> ZkOptions.from(options("session-timeout-ms", "0")));
        assertThrows(IllegalArgumentException.class, () -> ZkOptions.from(options("retry-max-attempts", "-1")));
    }

    @Test
    @DisplayName("without a credential there is none")
    void withoutCredential() {
        ZkOptions o = ZkOptions.from(options());
        assertNull(o.credential());
        assertEquals("", o.username());
        assertEquals("", o.auth());
    }

    @Test
    @DisplayName("the credential is the user and the password")
    void theCredential() {
        ZkOptions o = ZkOptions.from(options("username", "cdc", "auth", "secret"));
        assertEquals("cdc:secret", o.credential());
    }

    @Test
    @DisplayName("half a credential is rejected")
    void halfCredential() {
        assertThrows(IllegalArgumentException.class, () -> ZkOptions.from(options("username", "cdc")));
        assertThrows(IllegalArgumentException.class, () -> ZkOptions.from(options("auth", "secret")));
    }

    @Test
    @DisplayName("the password is not written in the log")
    void thePasswordIsMasked() {
        ZkOptions o = ZkOptions.from(options("username", "cdc", "auth", "secret"));
        assertFalse(o.toString().contains("secret"), "the password is in the log: " + o);
        assertTrue(o.toString().contains("cdc"));
    }

    @Test
    @DisplayName("the connection is not encrypted by default")
    void tlsIsOffByDefault() {
        ZkOptions o = ZkOptions.from(options());
        assertFalse(o.tls());
        assertTrue(o.tlsVerifyHostname(), "the name of the host has to be checked by default");
        assertEquals("", o.tlsCaFile());
        assertEquals("", o.tlsCertFile());
        assertEquals("", o.tlsKeyFile());
    }

    @Test
    @DisplayName("the options of the TLS are read")
    void readsTheTls() {
        ZkOptions o = ZkOptions.from(options(
                "tls", "true",
                "tls-ca-file", "/etc/cdc/ca.pem",
                "tls-cert-file", "/etc/cdc/client.pem",
                "tls-key-file", "/etc/cdc/client-key.pem",
                "tls-verify-hostname", "false"));
        assertTrue(o.tls());
        assertEquals("/etc/cdc/ca.pem", o.tlsCaFile());
        assertEquals("/etc/cdc/client.pem", o.tlsCertFile());
        assertEquals("/etc/cdc/client-key.pem", o.tlsKeyFile());
        assertFalse(o.tlsVerifyHostname());
    }

    @Test
    @DisplayName("the certificate of the client needs its private key")
    void halfTls() {
        assertThrows(
                IllegalArgumentException.class, () -> ZkOptions.from(options("tls-cert-file", "/etc/cdc/client.pem")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ZkOptions.from(options("tls-key-file", "/etc/cdc/client-key.pem")));
    }
}
