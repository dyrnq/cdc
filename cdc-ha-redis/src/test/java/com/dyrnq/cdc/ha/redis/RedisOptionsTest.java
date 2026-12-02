package com.dyrnq.cdc.ha.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of the options of the Redis backends of the HA mode; they do not need a Redis.
 */
class RedisOptionsTest {

    @Test
    @DisplayName("the defaults point at the local Redis")
    void theDefaults() {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of()));
        assertEquals("127.0.0.1", options.host());
        assertEquals(6379, options.port());
        assertEquals("", options.auth());
        assertEquals("", options.username());
        assertEquals(0, options.database());
        assertEquals(5000, options.timeoutMs());
        assertEquals("", options.keyPrefix());
        assertEquals(10000L, options.leaseMs());
    }

    @Test
    @DisplayName("the options are read from the namespace of the implementation")
    void theOptionsAreRead() {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of(
                "host",
                "10.0.0.9",
                "port",
                "6380",
                "auth",
                "s3cret",
                "username",
                "cdc",
                "database",
                "3",
                "timeout-ms",
                "1500",
                "key-prefix",
                "e2e-42:",
                "lease-ms",
                "2500")));
        assertEquals("10.0.0.9", options.host());
        assertEquals(6380, options.port());
        assertEquals("s3cret", options.auth());
        assertEquals("cdc", options.username());
        assertEquals(3, options.database());
        assertEquals(1500, options.timeoutMs());
        assertEquals("e2e-42:", options.keyPrefix());
        assertEquals(2500L, options.leaseMs());
    }

    @Test
    @DisplayName("the key of the deployment carries the prefix")
    void theKeyCarriesThePrefix() {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of("key-prefix", "e2e-42:")));
        assertEquals("e2e-42:cdc:offset:ha-test:3306", options.key("cdc:offset:ha-test:3306"));
        assertEquals(
                "cdc:offset:ha-test:3306",
                options.key("cdc:offset:ha-test:3306").substring(7));
    }

    @Test
    @DisplayName("a lease that is not positive is refused")
    void aLeaseThatIsNotPositiveIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> RedisOptions.from(SpiOptions.of(Map.of("lease-ms", "0"))));
        assertThrows(
                IllegalArgumentException.class, () -> RedisOptions.from(SpiOptions.of(Map.of("timeout-ms", "-1"))));
        assertThrows(IllegalArgumentException.class, () -> RedisOptions.from(SpiOptions.of(Map.of("database", "-1"))));
    }

    @Test
    @DisplayName("the key of the offset and the key of the lock have their own layout")
    void theLayoutOfTheKeys() {
        assertEquals("cdc:offset:ha-test:3306", RedisKeys.offsetKey("ha-test:3306"));
        assertEquals("cdc:lock:cdc-capture:ha-test:3306", RedisKeys.lockKey("cdc-capture:ha-test:3306"));
    }

    @Test
    @DisplayName("the implementations are registered under the type redis")
    void theTypeOfTheImplementations() {
        assertEquals("redis", new com.dyrnq.cdc.ha.redis.offset.RedisOffsetStoreProvider().type());
        assertEquals("redis", new com.dyrnq.cdc.ha.redis.election.RedisLeaderElectorProvider().type());
    }

    @Test
    @DisplayName("the TLS of the connection is off by default")
    void theTlsIsOffByDefault() {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of()));
        assertFalse(options.tls());
        // the name of the host is checked, the deployment has to say so when it does not want it
        assertTrue(options.tlsVerifyHostname());
        assertEquals("", options.tlsCaFile());
        assertEquals("", options.tlsCertFile());
        assertEquals("", options.tlsKeyFile());
    }

    @Test
    @DisplayName("the TLS of the connection is read")
    void theTlsIsRead() {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of(
                "tls", "true",
                "tls-ca-file", "/etc/cdc/ca.pem",
                "tls-cert-file", "/etc/cdc/client.pem",
                "tls-key-file", "/etc/cdc/client.key",
                "tls-verify-hostname", "false")));
        assertTrue(options.tls());
        assertEquals("/etc/cdc/ca.pem", options.tlsCaFile());
        assertEquals("/etc/cdc/client.pem", options.tlsCertFile());
        assertEquals("/etc/cdc/client.key", options.tlsKeyFile());
        assertFalse(options.tlsVerifyHostname());
    }
}
