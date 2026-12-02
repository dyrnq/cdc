package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;

/**
 * Unit tests of {@link MySqlSourceConfig} and {@link TransactionAssembler}.
 */
class MySqlSourceConfigTest {

    private static MySqlSourceConfig config() {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setHost("127.0.0.1");
        config.setPort(3306);
        config.setUsername("cdc");
        config.setPassword("cdc123");
        return config;
    }

    @Test
    @DisplayName("captures every table by default")
    void acceptsEverythingByDefault() {
        MySqlSourceConfig config = config();
        assertTrue(config.accept("demo", "t_order"));
        assertTrue(config.accept("other", "anything"));
    }

    @Test
    @DisplayName("filters by database")
    void filtersByDatabase() {
        MySqlSourceConfig config = config();
        config.setIncludeDatabases(Set.of("demo"));
        assertTrue(config.accept("demo", "t_order"));
        assertFalse(config.accept("other", "t_order"));

        config.setIncludeDatabases(Set.of());
        config.setExcludeDatabases(Set.of("mysql"));
        assertFalse(config.accept("mysql", "user"));
        assertTrue(config.accept("demo", "t_order"));
    }

    @Test
    @DisplayName("filters by table: supports db.table as well as the table name alone")
    void filtersByTable() {
        MySqlSourceConfig config = config();
        config.setIncludeTables(Set.of("demo.t_order"));
        assertTrue(config.accept("demo", "t_order"));
        assertFalse(config.accept("demo", "t_user"));

        config.setIncludeTables(Set.of("t_order"));
        assertTrue(config.accept("demo", "t_order"));
        assertTrue(config.accept("other", "t_order"));
        assertFalse(config.accept("other", "t_user"));
    }

    @Test
    @DisplayName("wildcard matching")
    void wildcard() {
        assertTrue(MySqlSourceConfig.wildcardMatch("t_*", "t_order"));
        assertTrue(MySqlSourceConfig.wildcardMatch("t_*", "t_"));
        assertFalse(MySqlSourceConfig.wildcardMatch("t_*", "order"));
        assertTrue(MySqlSourceConfig.wildcardMatch("*_order", "t_order"));
        assertTrue(MySqlSourceConfig.wildcardMatch("t?order", "t_order"));
        assertFalse(MySqlSourceConfig.wildcardMatch("t?order", "t_orders"));
        assertTrue(MySqlSourceConfig.wildcardMatch("*", "anything"));
        assertTrue(MySqlSourceConfig.wildcardMatch("exact", "exact"));
        assertFalse(MySqlSourceConfig.wildcardMatch("exact", "exactly"));
    }

    @Test
    @DisplayName("the excluded tables win over the included tables")
    void excludeWins() {
        MySqlSourceConfig config = config();
        config.setIncludeTables(Set.of("demo.*"));
        config.setExcludeTables(Set.of("demo.t_secret"));
        assertTrue(config.accept("demo", "t_order"));
        assertFalse(config.accept("demo", "t_secret"));
    }

    @Test
    @DisplayName("JDBC URL assembly")
    void jdbcUrl() {
        MySqlSourceConfig config = config();
        assertTrue(config.jdbcUrl().startsWith("jdbc:mysql://127.0.0.1:3306/"));
        assertTrue(config.jdbcUrl().contains("useSSL=false"));
    }

    @Test
    @DisplayName("transaction assembly: the records are only flushed on commit")
    void transactionAssembler() {
        TransactionAssembler tx = new TransactionAssembler();

        assertFalse(tx.isOpen());
        tx.begin("uuid:1");
        assertTrue(tx.isOpen());
        assertEquals("uuid:1", tx.gtid());

        tx.add(new CdcRecord("demo", "t_order", OpType.INSERT));
        tx.add(new CdcRecord("demo", "t_order", OpType.UPDATE_AFTER));
        assertEquals(2, tx.pendingCount());

        List<CdcRecord> committed = tx.commit();
        assertEquals(2, committed.size());
        assertFalse(tx.isOpen());
        assertEquals(0, tx.pendingCount());
    }

    @Test
    @DisplayName("transaction assembly: the rollback discards the buffer")
    void transactionRollback() {
        TransactionAssembler tx = new TransactionAssembler();
        tx.begin("uuid:1");
        tx.add(new CdcRecord("demo", "t_order", OpType.INSERT));
        tx.rollback();
        assertFalse(tx.isOpen());
        assertEquals(0, tx.commit().size());
    }
}
