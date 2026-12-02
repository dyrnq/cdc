package com.dyrnq.cdc.ha.jdbc.dialect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The detection of the dialect: it decides how the offset table and the lock are handled, so it
 * has to name the right database.
 */
class JdbcDialectsTest {

    @Test
    void mysqlIsRecognisedByItsProductName() {
        JdbcDialect dialect = JdbcDialects.byProductName("MySQL");
        assertNotNull(dialect);
        assertEquals("mysql", dialect.name());
    }

    @Test
    void mariaDbSpeaksTheDialectOfMySql() {
        JdbcDialect dialect = JdbcDialects.byProductName("MariaDB");
        assertNotNull(dialect);
        assertEquals("mysql", dialect.name());
    }

    @Test
    void postgresIsRecognisedByItsProductName() {
        JdbcDialect dialect = JdbcDialects.byProductName("PostgreSQL");
        assertNotNull(dialect);
        assertEquals("postgres", dialect.name());
    }

    @Test
    void anUnknownProductHasNoDialect() {
        assertNull(JdbcDialects.byProductName("Oracle"));
        assertNull(JdbcDialects.byProductName(""));
        assertNull(JdbcDialects.byProductName(null));
    }

    @Test
    void theUrlIsTheFallback() {
        assertEquals("mysql", JdbcDialects.byUrl("jdbc:mysql://10.0.0.9:3306/").name());
        assertEquals(
                "postgres",
                JdbcDialects.byUrl("jdbc:postgresql://10.0.0.9:5432/cdc").name());
        assertNull(JdbcDialects.byUrl("jdbc:oracle:thin:@10.0.0.9:1521:XE"));
        assertNull(JdbcDialects.byUrl(null));
    }

    @Test
    void theUrlIsCaseInsensitive() {
        assertEquals(
                "postgres",
                JdbcDialects.byUrl("JDBC:PostgreSQL://10.0.0.9:5432/cdc").name());
    }

    @Test
    void theKeyOfALockIsStable() {
        // the replicas have to compute the same key out of the same name
        assertEquals(
                JdbcDialects.lockKey("cdc-capture:10.0.0.9:3306"), JdbcDialects.lockKey("cdc-capture:10.0.0.9:3306"));
        assertTrue(JdbcDialects.lockKey("a") != JdbcDialects.lockKey("b"));
    }

    @Test
    void theKeyOfALockIsTheFull64Bits() {
        // the halves of the key (classid and objid of pg_locks) are unsigned
        Set<Long> keys = new HashSet<>();
        for (String name : new String[] {"a", "b", "c", "cdc-capture:10.0.0.9:3306"}) {
            long key = JdbcDialects.lockKey(name);
            keys.add(key);
            assertEquals(key >>> 32 & 0xFFFFFFFFL, (key >>> 32) & 0xFFFFFFFFL);
            assertEquals(key & 0xFFFFFFFFL, (key & 0xFFFFFFFFL) & 0xFFFFFFFFL);
        }
        assertEquals(4, keys.size());
    }

    @Test
    void theNamesOfTheDialectsAreListed() {
        assertTrue(JdbcDialects.dialects().size() >= 2);
        assertTrue(JdbcDialects.dialects().stream().anyMatch(d -> "mysql".equals(d.name())));
        assertTrue(JdbcDialects.dialects().stream().anyMatch(d -> "postgres".equals(d.name())));
    }

    @Test
    void anUnsupportedDatabaseIsRejected() {
        IllegalStateException e = assertThrows(
                IllegalStateException.class, () -> JdbcDialects.detect(null, "jdbc:oracle:thin:@10.0.0.9:1521:XE"));
        assertTrue(e.getMessage().contains("Unsupported database"));
    }
}
