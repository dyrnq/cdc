package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * Tests of the dialects: how the database is recognized and what the statements look like.
 */
class JdbcDialectsTest {

    @Test
    @DisplayName("the dialect is recognized by the name of the product")
    void theDialectByProductName() {
        assertInstanceOf(MysqlDialect.class, JdbcDialects.byProductName("MySQL"));
        assertInstanceOf(PostgresDialect.class, JdbcDialects.byProductName("PostgreSQL"));
        assertInstanceOf(MysqlDialect.class, JdbcDialects.byProductName("MariaDB"));
        assertNull(JdbcDialects.byProductName("H2"));
        assertNull(JdbcDialects.byProductName(""));
    }

    @Test
    @DisplayName("the dialect is recognized by the URL when the metadata cannot be read")
    void theDialectByUrl() {
        assertInstanceOf(MysqlDialect.class, JdbcDialects.byUrl("jdbc:mysql://127.0.0.1:3306/demo"));
        assertInstanceOf(MysqlDialect.class, JdbcDialects.byUrl("jdbc:mariadb://127.0.0.1:3306/demo"));
        assertInstanceOf(PostgresDialect.class, JdbcDialects.byUrl("jdbc:postgresql://127.0.0.1:5432/cdc"));
        assertNull(JdbcDialects.byUrl("jdbc:h2:mem:test"));
    }

    @Test
    @DisplayName("the dialects that are known")
    void theKnownDialects() {
        List<JdbcDialect> dialects = JdbcDialects.dialects();
        assertEquals(2, dialects.size());
        assertEquals("mysql", dialects.get(0).name());
        assertEquals("postgres", dialects.get(1).name());
    }

    @Test
    @DisplayName("MySQL quotes with a backtick")
    void theQuotingOfMySql() {
        JdbcDialect dialect = new MysqlDialect();
        assertEquals("`demo`.`t_order`", dialect.qualifiedName("demo", "t_order"));
        assertEquals("`t_order`", dialect.qualifiedName("", "t_order"));
        assertEquals("`a``b`", dialect.quote("a`b"));
    }

    @Test
    @DisplayName("PostgreSQL quotes with a double quote")
    void theQuotingOfPostgres() {
        JdbcDialect dialect = new PostgresDialect();
        assertEquals("\"demo\".\"t_order\"", dialect.qualifiedName("demo", "t_order"));
        assertEquals("\"t_order\"", dialect.qualifiedName(null, "t_order"));
    }

    @Test
    @DisplayName("the upsert of MySQL overwrites the row that is there")
    void theUpsertOfMySql() {
        JdbcDialect dialect = new MysqlDialect();
        String sql = dialect.upsertSql("`demo`.`t_order`", List.of("id", "name"), List.of("id"));
        assertEquals(
                "INSERT INTO `demo`.`t_order` (`id`, `name`) VALUES (?, ?) ON DUPLICATE KEY UPDATE"
                        + " `id` = VALUES(`id`), `name` = VALUES(`name`)",
                sql);
    }

    @Test
    @DisplayName("the upsert of PostgreSQL names the conflict target")
    void theUpsertOfPostgres() {
        JdbcDialect dialect = new PostgresDialect();
        String sql = dialect.upsertSql("\"demo\".\"t_order\"", List.of("id", "name"), List.of("id"));
        assertEquals(
                "INSERT INTO \"demo\".\"t_order\" (\"id\", \"name\") VALUES (?, ?) ON CONFLICT (\"id\")"
                        + " DO UPDATE SET \"name\" = EXCLUDED.\"name\"",
                sql);
    }

    @Test
    @DisplayName("the upsert of the standard SQL is a MERGE")
    void theUpsertOfTheStandardSql() {
        JdbcDialect dialect = new StandardDialect();
        String sql = dialect.upsertSql("\"t_order\"", List.of("id", "name"), List.of("id"));
        assertTrue(sql.startsWith("MERGE INTO \"t_order\" AS t USING (VALUES (?, ?)) AS s (\"id\", \"name\") ON"));
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET"));
        assertTrue(sql.contains("WHEN NOT MATCHED THEN INSERT"));
    }

    @Test
    @DisplayName("the table is created with its primary key")
    void theCreationOfTheTable() {
        JdbcDialect dialect = new MysqlDialect();
        List<ColumnSchema> columns = List.of(
                new ColumnSchema("id", ColumnSchema.BIGINT, 0, 0, 0, 0, false, true, false),
                new ColumnSchema("name", ColumnSchema.VARCHAR, 64, 0, 0, 0, true, false, false));
        String sql = dialect.createTableSql("`demo`.`t_order`", columns, List.of("id"));
        assertEquals(
                "CREATE TABLE IF NOT EXISTS `demo`.`t_order` (`id` BIGINT NOT NULL, `name` VARCHAR(64), "
                        + "PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                sql);
    }

    @Test
    @DisplayName("the delete addresses the columns of the conflict target")
    void theDelete() {
        JdbcDialect dialect = new MysqlDialect();
        assertEquals(
                "DELETE FROM `demo`.`t_order` WHERE `id` = ?", dialect.deleteSql("`demo`.`t_order`", List.of("id")));
    }
}
