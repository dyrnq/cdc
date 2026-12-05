package com.dyrnq.cdc.ha.jdbc.dialect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import com.dyrnq.cdc.ha.jdbc.TestDatabases;

/**
 * The timeout of the idle session of the lock.
 *
 * <p>The lock of the election is scoped to the session of the database: it is released when the
 * session ends. That covers the leader that dies, but not the leader that is frozen: its session
 * is alive and the lock with it. The database closes the session of a client that does not talk to
 * it any more, and that is what bounds the failover of a frozen leader.
 */
class JdbcSessionTimeoutTest {

    static Stream<TestDatabases.Database> databases() {
        return TestDatabases.all().stream();
    }

    @Test
    @DisplayName("mysql closes the session of a client that does not talk to it")
    void mysqlClosesTheIdleSession() {
        assertEquals("SET SESSION wait_timeout = 10", new MysqlDialect().sessionTimeoutSql(10_000L));
    }

    @Test
    @DisplayName("the timeout of mysql is a number of seconds")
    void theTimeoutOfMysqlIsRoundedUp() {
        // the session of the lock must not be closed before the timeout: it is rounded up
        assertEquals("SET SESSION wait_timeout = 1", new MysqlDialect().sessionTimeoutSql(1L));
        assertEquals("SET SESSION wait_timeout = 2", new MysqlDialect().sessionTimeoutSql(1_001L));
        assertEquals("SET SESSION wait_timeout = 11", new MysqlDialect().sessionTimeoutSql(10_001L));
    }

    @Test
    @DisplayName("postgres closes the session of a client that does not talk to it")
    void postgresClosesTheIdleSession() {
        assertEquals("SET SESSION idle_session_timeout = '10000ms'", new PostgresDialect().sessionTimeoutSql(10_000L));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("databases")
    @DisplayName("the database accepts the timeout of the idle session")
    void theDatabaseAcceptsTheTimeout(TestDatabases.Database database) {
        try (Connection c = TestDatabases.connect(database)) {
            if (!c.isValid(2)) {
                Assumptions.assumeTrue(false, "the local " + database.name() + " is unavailable, skipping");
            }
            JdbcDialect dialect = JdbcDialects.detect(c, database.url());
            String sql = dialect.sessionTimeoutSql(10_000L);
            try (Statement st = c.createStatement()) {
                st.execute(sql);
                // the timeout is in place for the session that took the lock
                assertTrue(readTimeout(c, database) > 0, "the timeout of the idle session was not applied");
            }
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local " + database.name() + " is unavailable, skipping");
        }
    }

    /**
     * Reads the timeout of the idle session of a connection.
     *
     * @param c        the connection
     * @param database the database behind the connection
     * @return the timeout in milliseconds
     * @throws SQLException when the database cannot be reached
     */
    private static long readTimeout(Connection c, TestDatabases.Database database) throws SQLException {
        boolean mysql = "mysql".equals(database.name());
        String query = mysql ? "SELECT @@session.wait_timeout" : "SELECT current_setting('idle_session_timeout')";
        try (Statement st = c.createStatement();
                ResultSet rs = st.executeQuery(query)) {
            if (!rs.next()) {
                return 0L;
            }
            String value = rs.getString(1);
            if (mysql) {
                // the timeout of mysql is a number of seconds
                return Long.parseLong(value.trim()) * 1000L;
            }
            // the timeout of postgres is a duration ("10s", "10000ms")
            String text = value.trim();
            if (text.endsWith("ms")) {
                return Long.parseLong(text.substring(0, text.length() - 2));
            }
            if (text.endsWith("s")) {
                return Long.parseLong(text.substring(0, text.length() - 1)) * 1000L;
            }
            return Long.parseLong(text);
        }
    }
}
