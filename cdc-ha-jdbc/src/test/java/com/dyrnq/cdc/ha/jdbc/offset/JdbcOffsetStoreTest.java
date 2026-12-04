package com.dyrnq.cdc.ha.jdbc.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.dyrnq.cdc.ha.jdbc.TestDatabases;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;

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

    /**
     * Breaks the record of the source in the table of the offset.
     *
     * @param database the database
     * @param values   the values of the broken record
     */
    private static void breakTheRecord(TestDatabases.Database database, String values) {
        String qualified = "mysql".equals(database.name())
                ? "`" + database.schema() + "`.`" + database.table() + "`"
                : "\"" + database.schema() + "\".\"" + database.table() + "\"";
        try (Connection c = TestDatabases.connect(database);
                Statement st = c.createStatement()) {
            st.executeUpdate("UPDATE " + qualified + " SET " + values + " WHERE source_id = '" + TEST_SOURCE + "'");
        } catch (SQLException e) {
            throw new IllegalStateException("failed to break the record of the offset: " + e.getMessage(), e);
        }
    }
}
