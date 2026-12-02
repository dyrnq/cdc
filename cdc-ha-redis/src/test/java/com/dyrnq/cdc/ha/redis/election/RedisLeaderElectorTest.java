package com.dyrnq.cdc.ha.redis.election;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.redis.RedisClients;
import com.dyrnq.cdc.ha.redis.RedisOptions;
import com.dyrnq.cdc.spi.SpiOptions;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Tests of {@link RedisLeaderElector}, the leader election of Redis.
 *
 * <p>They need a real Redis; when the local one is unavailable the tests are skipped.
 */
class RedisLeaderElectorTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 6379;

    /**
     * A prefix of its own, so that the test does not compete with a running capture.
     */
    private static String prefix;

    private static boolean available;

    @BeforeAll
    static void setUp() {
        available = reachable();
        prefix = "cdc-test:" + UUID.randomUUID().toString().substring(0, 8) + ":";
    }

    @BeforeEach
    void removeTheLock() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(prefix + "cdc:lock:cdc-capture:ha-test:3306");
        }
    }

    @AfterAll
    static void tearDown() {
        if (!available) {
            return;
        }
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(prefix + "cdc:lock:cdc-capture:ha-test:3306");
        }
    }

    private static RedisLeaderElector elector() {
        return elector(10000L);
    }

    private static RedisLeaderElector elector(long leaseMs) {
        RedisOptions options = RedisOptions.from(SpiOptions.of(Map.of(
                "host",
                HOST,
                "port",
                String.valueOf(PORT),
                "key-prefix",
                prefix,
                "lease-ms",
                String.valueOf(leaseMs))));
        return new RedisLeaderElector(
                RedisClients.createPool(options), options.key("cdc:lock:cdc-capture:ha-test:3306"), leaseMs);
    }

    @Test
    @DisplayName("only one candidate wins the election")
    void onlyOneCandidateWins() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector first = elector();
                RedisLeaderElector second = elector()) {
            assertTrue(first.tryAcquire(), "the first candidate did not win");
            assertFalse(second.tryAcquire(), "the second candidate won as well");
            assertTrue(first.isLeader());
            assertFalse(second.isLeader());
            assertEquals("redis", first.type());
        }
    }

    @Test
    @DisplayName("a released leadership is taken over by the standby")
    void releaseHandsTheLeadershipOver() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector leader = elector();
                RedisLeaderElector standby = elector()) {
            assertTrue(leader.tryAcquire());
            assertFalse(standby.tryAcquire());

            leader.release();
            assertFalse(leader.isLeader());

            assertTrue(standby.tryAcquire(), "the standby did not take over");
            assertTrue(standby.isLeader());
        }
    }

    @Test
    @DisplayName("the lease of the leader is renewed by the check")
    void theLeaseIsRenewedByTheCheck() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector leader = elector(2000L)) {
            assertTrue(leader.tryAcquire());
            assertTrue(leader.verify());
            assertTrue(leader.verify());
        }
    }

    @Test
    @DisplayName("a leader whose lease expired does not keep the leadership")
    void anExpiredLeaseLosesTheLeadership() throws Exception {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector leader = elector(300L);
                RedisLeaderElector standby = elector()) {
            assertTrue(leader.tryAcquire());
            assertFalse(standby.tryAcquire());

            // the leader is gone: its lease expires and the standby takes over
            Thread.sleep(600L);
            assertTrue(standby.tryAcquire(), "the standby did not take over the expired lease");

            // the old leader notices that it has been replaced
            assertFalse(leader.verify(), "the old leader still believes it is the leader");
            assertFalse(leader.isLeader());
        }
    }

    @Test
    @DisplayName("a leader that has been replaced does not release the lock of the new one")
    void anOldLeaderDoesNotReleaseTheLockOfTheNewOne() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector old = elector();
                RedisLeaderElector current = elector()) {
            assertTrue(old.tryAcquire());
            old.release();
            assertTrue(current.tryAcquire());

            // the old leader tries to release the lock of the new one: it must not succeed
            old.release();
            assertTrue(current.verify(), "the lock of the new leader was released by the old one");
        }
    }

    private static JedisPool pool() {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(4);
        return new JedisPool(config, HOST, PORT);
    }

    private static boolean reachable() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(HOST, PORT), 500);
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
