package com.dyrnq.cdc.sink.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the translation of the DDL of MySQL into the DDL of PostgreSQL, against a real
 * PostgreSQL.
 *
 * <p>They run against the PostgreSQL of the local machine; the database is skipped when it is not
 * available.
 */
class MysqlDdlTranslatorExecutionTest {

    private static final String URL = "jdbc:postgresql://127.0.0.1:5432/postgres";

    private static final String USER = "postgres";

    private static final String PASSWORD = "postgres";

    private static final String SCHEMA = "cdc_pg_ddl_test";

    /**
     * The statements of MySQL that PostgreSQL does not understand: they are translated before they
     * are applied.
     */
    private static final List<String> DDL = List.of(
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `after_column` INT NOT NULL DEFAULT 0 AFTER `name`",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `first_column` INT FIRST",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `reference_column` INT"
                    + " REFERENCES `demo`.`other` (`id`) ON DELETE CASCADE ON UPDATE NO ACTION",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `reference_set_null` INT REFERENCES `other` (`id`)"
                    + " ON DELETE SET NULL ON UPDATE RESTRICT",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `bit_column` BIT(1) NOT NULL DEFAULT b'0'",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `tiny_column` TINYINT(1) DEFAULT b'1'",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `bytes_column` BIT(4) DEFAULT b'0101'",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `boolean_column` TINYINT(1) DEFAULT 0",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `unique_column` INT UNIQUE KEY",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `format_column` INT COLUMN_FORMAT FIXED",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `storage_column` INT STORAGE DISK",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `quoted_column` VARCHAR(64) DEFAULT \"x\"",
            "ALTER TABLE `demo`.`t_order` ADD COLUMN `required_column` INT NOT NULL",
            "CREATE TABLE `demo`.`t_customer` (`id` BIGINT NOT NULL, `name` VARCHAR(64) KEY)");

    @BeforeEach
    void removeTheSchema() {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD);
                Statement statement = c.createStatement()) {
            statement.execute("DROP SCHEMA IF EXISTS \"" + SCHEMA + "\" CASCADE");
            statement.execute("CREATE SCHEMA \"" + SCHEMA + "\"");
        } catch (SQLException e) {
            Assumptions.assumeTrue(false, "the local PostgreSQL is unavailable, skipping");
        }
    }

    @Test
    @DisplayName("the DDL of MySQL is applied to a real PostgreSQL")
    void theDdlIsApplied() throws Exception {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD)) {
            try (Statement statement = c.createStatement()) {
                statement.execute("CREATE TABLE \"" + SCHEMA + "\".\"t_order\" (\"id\" BIGINT NOT NULL,"
                        + " \"name\" VARCHAR(64))");
                // the table has a row: a column that cannot be null cannot be added to it
                statement.execute(
                        "INSERT INTO \"" + SCHEMA + "\".\"t_order\" (\"id\", \"name\")" + " VALUES (1, 'first')");
            }
            for (String ddl : DDL) {
                String table = ddl.contains("t_customer") ? "t_customer" : "t_order";
                List<String> statements = MysqlDdlTranslator.translate(ddl, "demo", table, SCHEMA, table);
                assertTrue(statements != null && !statements.isEmpty(), ddl);
                for (String sql : statements) {
                    try (Statement statement = c.createStatement()) {
                        statement.execute(sql);
                    } catch (SQLException e) {
                        // the DDL of MySQL has to become a DDL that PostgreSQL accepts
                        throw new AssertionError("PostgreSQL refused: " + sql, e);
                    }
                }
            }
        }
    }

    @Test
    @DisplayName("the default of a bit column is the default of MySQL")
    void theDefaultOfABitColumn() throws Exception {
        try (Connection c = DriverManager.getConnection(URL, USER, PASSWORD)) {
            try (Statement statement = c.createStatement()) {
                statement.execute("CREATE TABLE \"" + SCHEMA + "\".\"t_order\" (\"id\" BIGINT NOT NULL)");
            }
            List<String> statements = MysqlDdlTranslator.translate(
                    "ALTER TABLE `demo`.`t_order` ADD COLUMN `flag` BIT(1) NOT NULL DEFAULT b'1'",
                    "demo",
                    "t_order",
                    SCHEMA,
                    "t_order");
            for (String sql : statements) {
                try (Statement statement = c.createStatement()) {
                    statement.execute(sql);
                }
            }
            try (Statement statement = c.createStatement();
                    var rows = statement.executeQuery("SELECT \"column_default\" FROM information_schema.columns"
                            + " WHERE table_schema = '" + SCHEMA + "' AND table_name = 't_order'"
                            + " AND column_name = 'flag'")) {
                assertTrue(rows.next());
                assertEquals("true", rows.getString(1));
            }
        }
    }
}
