package com.dyrnq.cdc.ha.jdbc.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.dyrnq.cdc.ha.jdbc.TestDatabases;
import com.dyrnq.cdc.ha.jdbc.election.JdbcLeaderElector;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

/**
 * Tests of {@link JdbcOffsetStore}, the shared offset storage of a JDBC database.
 *
 * <p>They run against the MySQL and the PostgreSQL of the local machine; the databases that are
 * not available are skipped.
 */
class JdbcOffsetStoreTest {

    private static final String SOURCE_ID = "ha-test:3306";

    /**
     * A source of its own, so that the test does not touch the offset of a running capture.
     */
    private static final String TEST_SOURCE = "ha-jdbc-test:3306";

    /**
     * The name of the lock of the election of the tests.
     */
    private static final String LOCK_NAME = "cdc-capture-ha-jdbc-test";

    @AfterAll
    static void tearDown() {
        for (TestDatabases.Database database : TestDatabases.all()) {
            TestDatabases.drop(database);
        }
    }

    @BeforeEach
    void removeTheTable() {
        for (TestDatabases.Database database : TestDatabases.all()) {
            TestDatabases.drop(database);
        }
    }

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    private static JdbcOffsetStore store(TestDatabases.Database database) {
        return new JdbcOffsetStore(
                database.url(),
                database.username(),
                database.password(),
                database.schema(),
                database.table(),
                TEST_SOURCE,
                true);
    }

    private static void assumeAvailable(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database)) {
            assertNotNull(c);
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local " + database.name() + " is unavailable, skipping");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("there is no offset before the first term")
    void theOffsetIsEmptyBeforeTheFirstTerm(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        assertNull(store.load());
        assertEquals(0L, store.epoch());
        assertTrue(store.shared());
        assertEquals("jdbc", store.type());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the term bumps the fencing token")
    void theTermBumpsTheFencingToken(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        assertEquals(1L, store.beginTerm());
        assertEquals(1L, store.epoch());
        // the table has been created and the row of the source is in it, so the next term moves
        // the token on
        assertEquals(2L, store.beginTerm());
        assertEquals(2L, store.epoch());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the term that is stored is visible to the other replicas")
    void theStoredTermIsVisibleToTheOtherReplicas(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        // no term has been started yet
        assertEquals(0L, store.currentEpoch());

        assertEquals(1L, store.beginTerm());
        assertEquals(1L, store.currentEpoch());

        // another replica takes over: the token moves on, and the standby sees the token of the
        // leader it waits for
        JdbcOffsetStore standby = store(database);
        assertEquals(1L, standby.currentEpoch());
        assertEquals(2L, standby.beginTerm());
        assertEquals(2L, standby.currentEpoch());
        assertEquals(2L, store.currentEpoch());
        store.close();
        standby.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the offset survives a round trip")
    void theOffsetSurvivesARoundTrip(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        BinlogOffset offset = new BinlogOffset("mysql-bin.000004", 25969);
        offset.setGtid("abc:1-5");
        offset.setEventTs(1700000000000L);
        store.save(offset);

        BinlogOffset loaded = store.load();
        assertNotNull(loaded);
        assertEquals("mysql-bin.000004", loaded.getFile());
        assertEquals(25969L, loaded.getPosition());
        assertEquals("abc:1-5", loaded.getGtid());
        assertEquals(1700000000000L, loaded.getEventTs());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a leader that has been replaced cannot write the offset")
    void aReplacedLeaderCannotWriteTheOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore leader = store(database);
        leader.beginTerm();
        leader.save(new BinlogOffset("mysql-bin.000004", 100));

        // another replica takes over: the epoch moves on
        JdbcOffsetStore standby = store(database);
        standby.beginTerm();
        assertEquals(2L, standby.epoch());

        // the old leader is fenced: its write is rejected
        assertThrows(OffsetFencedException.class, () -> leader.save(new BinlogOffset("mysql-bin.000004", 200)));
        // the new leader writes
        standby.save(new BinlogOffset("mysql-bin.000004", 300));
        BinlogOffset loaded = standby.load();
        assertNotNull(loaded);
        assertEquals(300L, loaded.getPosition());
        leader.close();
        standby.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the offset of another source is not touched")
    void theOffsetOfAnotherSourceIsNotTouched(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        store.save(new BinlogOffset("mysql-bin.000004", 100));

        JdbcOffsetStore other = new JdbcOffsetStore(
                database.url(),
                database.username(),
                database.password(),
                database.schema(),
                database.table(),
                SOURCE_ID,
                true);
        assertNull(other.load());
        other.close();
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an invalid identifier is rejected")
    void anInvalidIdentifierIsRejected(TestDatabases.Database database) {
        assumeAvailable(database);
        assertThrows(
                IllegalArgumentException.class,
                () -> new JdbcOffsetStore(
                        database.url(),
                        database.username(),
                        database.password(),
                        database.schema(),
                        "offset; DROP TABLE x",
                        TEST_SOURCE,
                        true));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the offset is not saved before the first term")
    void theOffsetIsNotSavedBeforeTheFirstTerm(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        assertThrows(IllegalStateException.class, () -> store.save(new BinlogOffset("mysql-bin.000004", 100)));
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a write that fails is not mistaken for a written offset")
    void aWriteThatFailsIsNotMistakenForAWrittenOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();

        // the table is gone: the write cannot succeed
        TestDatabases.drop(database);

        IllegalStateException e =
                assertThrows(IllegalStateException.class, () -> store.save(new BinlogOffset("mysql-bin.000004", 100)));
        assertTrue(e.getMessage().contains("Failed to save the offset"), e.getMessage());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the table is not created when the account may not create it")
    void theTableIsNotCreatedWhenTheAccountMayNotCreateIt(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = new JdbcOffsetStore(
                database.url(),
                database.username(),
                database.password(),
                database.schema(),
                database.table(),
                TEST_SOURCE,
                false);
        // the term fails, because the table does not exist
        assertThrows(IllegalStateException.class, store::beginTerm);
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the store does not read the offset of a table that does not exist as an empty one")
    void aMissingTableIsNotAnEmptyOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = new JdbcOffsetStore(
                database.url(),
                database.username(),
                database.password(),
                database.schema(),
                "cdc_offset_missing",
                TEST_SOURCE,
                false);
        // a read failure must not be mistaken for "there is no offset yet"
        assertThrows(IllegalStateException.class, store::load);
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the empty record of a term is not a broken offset")
    void theEmptyRecordOfATermIsNotABrokenOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();

        assertNull(store.load(), "the term has not written an offset yet: there is no offset, nothing is broken");
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a record with a position that is not one is not an empty offset")
    void aRecordWithABrokenPositionIsNotAnEmptyOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        breakTheRecord(database, "binlog_position = -1");

        OffsetStoreCorruptedException e = assertThrows(OffsetStoreCorruptedException.class, store::load);

        assertTrue(e.getMessage().contains("cannot be used"), e.getMessage());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a record without a file is not an empty offset")
    void aRecordWithoutAFileIsNotAnEmptyOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        breakTheRecord(database, "binlog_file = '', binlog_position = 4711");

        assertThrows(OffsetStoreCorruptedException.class, store::load);
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the broken record is kept until the capture writes a new offset")
    void theBrokenRecordIsKeptUntilTheFirstWrite(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        breakTheRecord(database, "binlog_position = -1");

        // the capture cannot read the offset any more: it has to know that the offset was lost
        assertThrows(OffsetStoreCorruptedException.class, store::load);

        // the capture starts from another position and writes it: the record is usable again
        store.save(new BinlogOffset("mysql-bin.000004", 100));
        BinlogOffset loaded = store.load();
        assertNotNull(loaded);
        assertEquals(100L, loaded.getPosition());
        store.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a position that is not a number is a corrupted offset")
    void aPositionThatIsNotANumberIsACorruptedOffset(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        store.beginTerm();
        // the column of the position holds a text: the number cannot be read any more
        alterThePositionColumn(database);
        breakTheRecord(database, "binlog_position = 'not-a-number'");

        // The capture has to know that the offset was lost: the message says that the offset
        // cannot be used, and not what the driver says.
        OffsetStoreCorruptedException e = assertThrows(OffsetStoreCorruptedException.class, store::load);
        assertTrue(e.getMessage().contains("cannot be used"), e.getMessage());
        store.close();
    }

    /**
     * Breaks the record of the source in the table of the offset.
     *
     * @param database the database
     * @param values   the values of the broken record
     */
    private static void breakTheRecord(TestDatabases.Database database, String values) {
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            st.executeUpdate("UPDATE " + qualified(database, database.table()) + " SET " + values
                    + " WHERE source_id = '" + TEST_SOURCE + "'");
        } catch (SQLException e) {
            throw new IllegalStateException("failed to break the record of the offset: " + e.getMessage(), e);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a storage that was reset is not rebuilt with the epoch of the writer")
    void aResetStorageIsNotRebuilt(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore leader = store(database);
        leader.beginTerm();
        leader.save(new BinlogOffset("mysql-bin.000004", 100));

        // The record of the offset is gone: the storage has been emptied (or restored from a
        // backup) behind the back of the capture.
        deleteTheOffsetRow(database);

        // The term does not rebuild the record with the epoch of the writer: the capture does not
        // know where it is, so it says what has to be repaired.
        OffsetStoreResetException e = assertThrows(OffsetStoreResetException.class, leader::beginTerm);
        assertTrue(e.getMessage().contains("reset"), e.getMessage());

        // The write of the offset is refused as well.
        assertThrows(OffsetStoreResetException.class, () -> leader.save(new BinlogOffset("mysql-bin.000004", 200)));

        // The record of the offset is still gone: it was not rebuilt.
        assertFalse(theOffsetRowExists(database), "the record of the offset must not be rebuilt");
        leader.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("an offset that is restored does not give the write right back")
    void aRestoredOffsetDoesNotGiveTheWriteRightBack(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore leader = store(database);
        leader.beginTerm();
        leader.save(new BinlogOffset("mysql-bin.000004", 100));

        // another replica takes over: the token moves on
        JdbcOffsetStore standby = store(database);
        standby.beginTerm();
        assertEquals(2L, standby.epoch());

        // The operator restores the record of the offset from a backup: the epoch of the record
        // goes back to the epoch of the leader that was replaced.
        restoreTheEpochOfTheOffset(database, 1L);

        // The leader that was replaced cannot write any more: the token of the leadership lives in
        // a record of its own, and the restore of the offset does not move it.
        assertThrows(OffsetFencedException.class, () -> leader.save(new BinlogOffset("mysql-bin.000004", 200)));

        // The real leader writes.
        standby.save(new BinlogOffset("mysql-bin.000004", 300));
        BinlogOffset loaded = standby.load();
        assertNotNull(loaded);
        assertEquals(300L, loaded.getPosition());
        leader.close();
        standby.close();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a leader that does not hold the lock anymore cannot take a term")
    void aLeaderThatDoesNotHoldTheLockCannotTakeATerm(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcOffsetStore store = store(database);
        assertEquals(1L, store.beginTerm());

        JdbcLeaderElector elector =
                new JdbcLeaderElector(database.url(), database.username(), database.password(), LOCK_NAME);
        try {
            assertTrue(elector.tryAcquire(), "the lock was not taken");
            LeadershipLock held = elector.lock();

            // the term is taken while the lock is held
            assertEquals(2L, store.beginTerm(held));

            // The lock is given back: the leadership is lost, but the process does not know it
            // yet.
            elector.release();

            // The leader that was replaced tries to take a term: it does not hold the lock any
            // more, so the token of the term may not move. It would fence the leader that
            // replaced it out.
            OffsetFencedException e = assertThrows(OffsetFencedException.class, () -> store.beginTerm(held));
            assertTrue(e.getMessage().contains("not held anymore"), e.getMessage());

            // The token of the term did not move: the leader that holds the leadership keeps it.
            assertEquals(2L, theTokenOfTheTerm(database));
        } finally {
            elector.close();
            store.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("two candidates that take over at the same time do not share the epoch")
    void twoCandidatesThatTakeOverAtTheSameTimeDoNotShareTheEpoch(TestDatabases.Database database) throws Exception {
        assumeAvailable(database);
        JdbcOffsetStore storeOfTheOldLeader = store(database);
        JdbcOffsetStore storeOfTheNewLeader = store(database);
        JdbcLeaderElector old =
                new JdbcLeaderElector(database.url(), database.username(), database.password(), LOCK_NAME);
        JdbcLeaderElector current =
                new JdbcLeaderElector(database.url(), database.username(), database.password(), LOCK_NAME);
        try {
            assertTrue(old.tryAcquire(), "the lock was not taken");
            LeadershipLock held = old.lock();

            // the term is taken while the lock is held
            assertEquals(1L, storeOfTheOldLeader.beginTerm(held));

            // The lock is given back and another candidate takes it over: the process that was
            // replaced does not know it yet.
            old.release();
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
            assertEquals(2L, theTokenOfTheTerm(database));
            assertEquals(2L, storeOfTheNewLeader.epoch());
            assertEquals(1L, storeOfTheOldLeader.epoch(), "the leader that was replaced took a term");

            // The real leader is not fenced out: it still writes the offset.
            storeOfTheNewLeader.save(new BinlogOffset("mysql-bin.000004", 300));
            BinlogOffset loaded = storeOfTheNewLeader.load();
            assertNotNull(loaded);
            assertEquals(300L, loaded.getPosition());
        } finally {
            old.close();
            current.close();
            storeOfTheOldLeader.close();
            storeOfTheNewLeader.close();
        }
    }

    /**
     * @param database the database
     * @return the token of the term that is stored right now
     */
    private static long theTokenOfTheTerm(TestDatabases.Database database) {
        String table = JdbcOffsetStore.defaultTermTable(database.table());
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT epoch FROM " + qualified(database, table)
                        + " WHERE source_id = '" + TEST_SOURCE + "'")) {
            return rs.next() ? rs.getLong(1) : 0L;
        } catch (SQLException e) {
            throw new IllegalStateException("failed to read the token of the term: " + e.getMessage(), e);
        }
    }

    /**
     * Removes the record of the source from the table of the offset.
     *
     * @param database the database
     */
    private static void deleteTheOffsetRow(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            st.executeUpdate("DELETE FROM " + qualified(database, database.table()) + " WHERE source_id = '"
                    + TEST_SOURCE + "'");
        } catch (SQLException e) {
            throw new IllegalStateException("failed to remove the record of the offset: " + e.getMessage(), e);
        }
    }

    /**
     * Writes the epoch of the leader that was replaced back into the record of the offset, the way
     * a restore of a backup would.
     *
     * @param database the database
     * @param epoch    the epoch of the backup
     */
    private static void restoreTheEpochOfTheOffset(TestDatabases.Database database, long epoch) {
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            st.executeUpdate("UPDATE " + qualified(database, database.table()) + " SET epoch = " + epoch
                    + " WHERE source_id = '" + TEST_SOURCE + "'");
        } catch (SQLException e) {
            throw new IllegalStateException("failed to restore the record of the offset: " + e.getMessage(), e);
        }
    }

    /**
     * @param database the database
     * @return whether the record of the source is in the table of the offset
     */
    private static boolean theOffsetRowExists(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT 1 FROM " + qualified(database, database.table())
                    + " WHERE source_id = '" + TEST_SOURCE + "'")) {
                return rs.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("failed to read the record of the offset: " + e.getMessage(), e);
        }
    }

    /**
     * @param database the database
     * @param table    the name of the table
     * @return the qualified name of the table, quoted the way the database wants it
     */
    private static String qualified(TestDatabases.Database database, String table) {
        return "mysql".equals(database.name())
                ? "`" + database.schema() + "`.`" + table + "`"
                : "\"" + database.schema() + "\".\"" + table + "\"";
    }

    /**
     * Turns the column of the position into a text, so that a position that is not a number can be
     * written in it.
     *
     * @param database the database
     */
    private static void alterThePositionColumn(TestDatabases.Database database) {
        String statement = "mysql".equals(database.name())
                ? "ALTER TABLE " + qualified(database, database.table())
                        + " MODIFY binlog_position VARCHAR(64) NOT NULL DEFAULT ''"
                : "ALTER TABLE " + qualified(database, database.table())
                        + " ALTER COLUMN binlog_position TYPE VARCHAR(64)";
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            st.executeUpdate(statement);
        } catch (SQLException e) {
            throw new IllegalStateException("failed to alter the column of the position: " + e.getMessage(), e);
        }
    }
}
