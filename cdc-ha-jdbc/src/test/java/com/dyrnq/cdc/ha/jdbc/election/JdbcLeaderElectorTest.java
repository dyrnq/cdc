package com.dyrnq.cdc.ha.jdbc.election;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.dyrnq.cdc.ha.jdbc.TestDatabases;

/**
 * Tests of {@link JdbcLeaderElector}, the leader election of a JDBC database.
 *
 * <p>They run against the MySQL and the PostgreSQL of the local machine; the databases that are
 * not available are skipped.
 */
class JdbcLeaderElectorTest {

    /**
     * A lock of its own, so that the test does not compete with a running capture.
     */
    private static final String LOCK = "cdc-ha-jdbc-test:election";

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    private static JdbcLeaderElector elector(TestDatabases.Database database, String lockName) {
        return new JdbcLeaderElector(database.url(), database.username(), database.password(), lockName);
    }

    private static void assumeAvailable(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database)) {
            assertTrue(c.isValid(2));
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local " + database.name() + " is unavailable, skipping");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("exactly one of the two candidates holds the lock")
    void exactlyOneHoldsTheLock(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcLeaderElector a = elector(database, LOCK);
        JdbcLeaderElector b = elector(database, LOCK);
        try {
            assertTrue(a.tryAcquire());
            assertFalse(b.tryAcquire());
            assertTrue(a.isLeader());
            assertFalse(b.isLeader());
            // the leader still holds it
            assertTrue(a.verify());
            // the standby does not hold it
            assertFalse(b.verify());
        } finally {
            a.close();
            b.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the standby takes over when the leader gives the lock back")
    void theStandbyTakesOver(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcLeaderElector a = elector(database, LOCK);
        JdbcLeaderElector b = elector(database, LOCK);
        try {
            assertTrue(a.tryAcquire());
            assertFalse(b.tryAcquire());
            a.release();
            assertFalse(a.isLeader());
            assertTrue(b.tryAcquire());
            assertTrue(b.isLeader());
        } finally {
            a.close();
            b.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the lock is released when the leader closes its connection")
    void theLockIsReleasedWhenTheConnectionDies(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcLeaderElector a = elector(database, LOCK);
        JdbcLeaderElector b = elector(database, LOCK);
        try {
            assertTrue(a.tryAcquire());
            assertFalse(b.tryAcquire());
            // the leader dies without any cleanup: the database releases the lock
            a.close();
            assertTrue(b.tryAcquire());
            assertTrue(b.isLeader());
        } finally {
            b.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("a candidate that does not hold the lock does not become the leader")
    void aCandidateThatDoesNotHoldTheLockIsNotTheLeader(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcLeaderElector holder = elector(database, LOCK);
        JdbcLeaderElector candidate = elector(database, LOCK);
        try {
            // the lock is taken by the other candidate
            assertTrue(holder.tryAcquire());
            assertFalse(candidate.tryAcquire());
            assertFalse(candidate.isLeader());
            assertFalse(candidate.verify());
        } finally {
            holder.close();
            candidate.close();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the type of the election is jdbc")
    void theTypeOfTheElection(TestDatabases.Database database) {
        assumeAvailable(database);
        JdbcLeaderElector a = elector(database, LOCK);
        try {
            assertEquals("jdbc", a.type());
            assertEquals(LOCK, a.lockName());
        } finally {
            a.close();
        }
    }
}
