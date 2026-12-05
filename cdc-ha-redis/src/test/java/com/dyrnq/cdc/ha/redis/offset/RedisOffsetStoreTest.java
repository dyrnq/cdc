package com.dyrnq.cdc.ha.redis.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.ha.redis.RedisClients;
import com.dyrnq.cdc.ha.redis.RedisKeys;
import com.dyrnq.cdc.ha.redis.RedisOptions;
import com.dyrnq.cdc.ha.redis.election.RedisLeaderElector;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Tests of {@link RedisOffsetStore}, the shared offset storage of Redis.
 *
 * <p>They need a real Redis; when the local one is unavailable the tests are skipped.
 */
class RedisOffsetStoreTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 6379;

    private static final String SOURCE_ID = "ha-test:3306";

    /**
     * The name of the lock of the election of the tests.
     */
    private static final String LOCK_NAME = "cdc-capture:ha-test:3306";

    /**
     * A prefix of its own, so that the test does not touch the offset of a running capture.
     */
    private static String prefix;

    private static boolean available;

    @BeforeAll
    static void setUp() {
        available = reachable();
        prefix = "cdc-test:" + UUID.randomUUID().toString().substring(0, 8) + ":";
    }

    @BeforeEach
    void removeTheOffset() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            // The token of the leadership has to go as well: a token that is left behind would
            // make the next test look like a storage that has been reset. The lock of the election
            // has to go as well: a lock that is left behind would keep the candidates out.
            jedis.del(offsetKey(), termKey(), lockKey());
        }
    }

    @AfterAll
    static void tearDown() {
        if (!available) {
            return;
        }
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(offsetKey(), termKey(), lockKey());
        }
    }

    /**
     * @return the key of the hash that holds the offset
     */
    private static String offsetKey() {
        return prefix + RedisKeys.OFFSET_PREFIX + SOURCE_ID;
    }

    /**
     * @return the key that holds the token of the leadership
     */
    private static String termKey() {
        return prefix + RedisKeys.TERM_PREFIX + SOURCE_ID;
    }

    /**
     * @return the key that holds the lock of the election
     */
    private static String lockKey() {
        return prefix + RedisKeys.LOCK_PREFIX + RedisKeys.segment(LOCK_NAME);
    }

    private static RedisOffsetStore store() {
        RedisOptions options = options();
        return new RedisOffsetStore(
                RedisClients.createPool(options),
                options.key(RedisKeys.offsetKey(SOURCE_ID)),
                options.key(RedisKeys.termKey(SOURCE_ID)),
                SOURCE_ID,
                options.instance());
    }

    /**
     * @return the options of the backend, the ones of the tests
     */
    private static RedisOptions options() {
        return RedisOptions.from(
                SpiOptions.of(Map.of("host", HOST, "port", String.valueOf(PORT), "key-prefix", prefix)));
    }

    /**
     * @return an election that competes for the lock of the tests
     */
    private static RedisLeaderElector elector() {
        RedisOptions options = options();
        return new RedisLeaderElector(
                RedisClients.createPool(options),
                options.key(RedisKeys.lockKey(LOCK_NAME)),
                options.instance(),
                options.leaseMs());
    }

    @Test
    @DisplayName("there is no offset before anything has been saved")
    void loadWithoutHash() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            assertNull(store.load());
        }
    }

    @Test
    @DisplayName("the offset survives a round trip")
    void saveAndLoad() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            store.beginTerm();
            store.save(new BinlogOffset("mysql-bin.000007", 45678L, "uuid:1-10", 1700000000000L));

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
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            assertEquals(1L, store.beginTerm());
            assertEquals(2L, store.beginTerm());
            assertEquals(3L, store.beginTerm());
            assertEquals(3L, store.epoch());
        }
    }

    @Test
    @DisplayName("the term that is stored is visible to the other replicas")
    void theStoredTermIsVisibleToTheOtherReplicas() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            // no term has been started yet
            assertEquals(0L, store.currentEpoch());
            assertEquals(1L, store.beginTerm());
            assertEquals(1L, store.currentEpoch());

            // the other replica of the same source sees the term that is stored
            try (RedisOffsetStore standby = store()) {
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
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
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
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore old = store();
                RedisOffsetStore current = store()) {
            old.beginTerm();
            // the other leader takes over: the epoch moves on
            assertEquals(2L, current.beginTerm());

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
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            assertThrows(IllegalStateException.class, () -> store.save(new BinlogOffset("mysql-bin.000001", 100L)));
        }
    }

    @Test
    @DisplayName("the storage is shared between the replicas")
    void isShared() {
        try (RedisOffsetStore store = store()) {
            assertTrue(store.shared());
            assertEquals("redis", store.type());
        }
    }

    @Test
    @DisplayName("a storage that cannot be read fails loudly instead of pretending there is no offset")
    void loadFailsLoudly() {
        RedisOptions unreachable =
                RedisOptions.from(SpiOptions.of(Map.of("host", "127.0.0.1", "port", "1", "timeout-ms", "500")));
        try (RedisOffsetStore store =
                new RedisOffsetStore(RedisClients.createPool(unreachable), "cdc:offset:unreachable", "unreachable")) {
            assertThrows(IllegalStateException.class, store::load);
        }
    }

    @Test
    @DisplayName("the offset is not written when it is not usable")
    void anUnusableOffsetIsIgnored() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            store.beginTerm();
            store.save(null);
            store.save(new BinlogOffset("", 0L));
            assertNull(store.load());
        }
    }

    @Test
    @DisplayName("a record with a position that is not a number is not an empty offset")
    void aRecordWithABrokenPositionIsNotAnEmptyOffset() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        writeTheRecord(Map.of("file", "mysql-bin.000001", "position", "broken"));

        try (RedisOffsetStore store = store()) {
            OffsetStoreCorruptedException e = assertThrows(OffsetStoreCorruptedException.class, store::load);
            assertTrue(e.getMessage().contains("not a number"), e.getMessage());
        }
    }

    @Test
    @DisplayName("a record without a position is not an empty offset")
    void aRecordWithoutAPositionIsNotAnEmptyOffset() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        writeTheRecord(Map.of("file", "mysql-bin.000001"));

        try (RedisOffsetStore store = store()) {
            assertThrows(OffsetStoreCorruptedException.class, store::load);
        }
    }

    @Test
    @DisplayName("the record of a term that has not saved anything is not a broken offset")
    void theRecordOfATermIsNotABrokenOffset() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore store = store()) {
            store.beginTerm();

            assertNull(store.load(), "the term has not written an offset yet: there is no offset, nothing is broken");
        }
    }

    @Test
    @DisplayName("the broken record is kept until the capture writes a new offset")
    void theBrokenRecordIsKeptUntilTheFirstWrite() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");
        writeTheRecord(Map.of("file", "mysql-bin.000001", "position", "broken"));

        try (RedisOffsetStore store = store()) {
            // the capture cannot read the offset any more: it has to know that the offset was lost
            assertThrows(OffsetStoreCorruptedException.class, store::load);

            // the capture starts from another position and writes it: the record is usable again
            store.beginTerm();
            store.save(new BinlogOffset("mysql-bin.000004", 100L));
            BinlogOffset loaded = store.load();
            assertNotNull(loaded);
            assertEquals(100L, loaded.getPosition());
        }
    }

    @Test
    @DisplayName("a storage that was reset is not rebuilt with the epoch of the writer")
    void aResetStorageIsNotRebuilt() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore leader = store()) {
            leader.beginTerm();
            leader.save(new BinlogOffset("mysql-bin.000007", 45678L));

            // The record of the offset is gone: the storage has been emptied behind the back of the
            // capture.
            removeTheRecordOfTheOffset();

            // The term does not rebuild the record with the epoch of the writer: the capture does
            // not know where it is, so it says what has to be repaired.
            assertThrows(OffsetStoreResetException.class, leader::beginTerm);
            // The write of the offset is refused as well.
            assertThrows(
                    OffsetStoreResetException.class, () -> leader.save(new BinlogOffset("mysql-bin.000007", 50000L)));
            // The record of the offset is still gone: it was not rebuilt.
            assertFalse(theRecordOfTheOffsetExists(), "the record of the offset must not be rebuilt");
        }
    }

    @Test
    @DisplayName("an offset that is restored does not give the write right back")
    void aRestoredOffsetDoesNotGiveTheWriteRightBack() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisOffsetStore leader = store();
                RedisOffsetStore standby = store()) {
            leader.beginTerm();
            leader.save(new BinlogOffset("mysql-bin.000007", 45678L));

            // another replica takes over: the token moves on
            assertEquals(2L, standby.beginTerm());

            // The operator restores the record of the offset from a backup: the epoch of the
            // record goes back to the epoch of the leader that was replaced.
            restoreTheEpochOfTheOffset(1L);

            // The leader that was replaced cannot write any more: the token of the leadership lives
            // in a key of its own, and the restore of the offset does not move it.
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
    void aLeaderThatDoesNotHoldTheLockCannotTakeATerm() {
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector old = elector();
                RedisLeaderElector current = elector();
                RedisOffsetStore store = store()) {
            assertTrue(old.tryAcquire(), "the leadership was not taken");
            LeadershipLock held = old.lock();

            // the term is taken while the lock is held
            assertEquals(1L, store.beginTerm(held));

            // The lease of the lock expires and another candidate takes the lock over: the
            // process that was replaced does not know it yet.
            expireTheLock();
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
        Assumptions.assumeTrue(available, "the local Redis is unavailable, skipping");

        try (RedisLeaderElector old = elector();
                RedisLeaderElector current = elector();
                RedisOffsetStore storeOfTheOldLeader = store();
                RedisOffsetStore storeOfTheNewLeader = store()) {
            assertTrue(old.tryAcquire(), "the leadership was not taken");
            LeadershipLock held = old.lock();

            // the term is taken while the lock is held
            assertEquals(1L, storeOfTheOldLeader.beginTerm(held));

            // The lease of the lock expires and another candidate takes the lock over: the
            // process that was replaced does not know it yet.
            expireTheLock();
            assertTrue(current.tryAcquire(), "the lock was not taken over");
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
     * Lets the lease of the lock expire, the way it does when the leader does not renew it.
     */
    private static void expireTheLock() {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(lockKey());
        }
    }

    /**
     * @return the token of the term that is stored right now
     */
    private static long theTokenOfTheTerm() {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            String value = jedis.get(termKey());
            return value == null ? 0L : Long.parseLong(value.trim());
        }
    }

    /**
     * Writes a record of the offset into the hash, as if something else had written it.
     *
     * @param fields the fields of the record
     */
    private static void writeTheRecord(Map<String, String> fields) {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.hset(offsetKey(), fields);
        }
    }

    /**
     * Removes the record of the offset, as if the storage had been emptied behind the back of the
     * capture.
     */
    private static void removeTheRecordOfTheOffset() {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.del(offsetKey());
        }
    }

    /**
     * Writes the epoch of the leader that was replaced back into the record of the offset, the way
     * a restore of a backup would.
     *
     * @param epoch the epoch of the backup
     */
    private static void restoreTheEpochOfTheOffset(long epoch) {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            jedis.hset(offsetKey(), RedisOffsetStore.FIELD_EPOCH, String.valueOf(epoch));
        }
    }

    /**
     * @return whether the record of the offset is in the Redis
     */
    private static boolean theRecordOfTheOffsetExists() {
        try (JedisPool pool = pool();
                Jedis jedis = pool.getResource()) {
            return jedis.exists(offsetKey());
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
