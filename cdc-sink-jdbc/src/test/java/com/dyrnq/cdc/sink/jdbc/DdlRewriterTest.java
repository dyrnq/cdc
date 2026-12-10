package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the rewriting of the name of the table of a DDL.
 */
class DdlRewriterTest {

    private final JdbcDialect mysql = new MysqlDialect();
    private final JdbcDialect postgres = new PostgresDialect();

    @Test
    @DisplayName("the name of the table is rewritten")
    void theNameIsRewritten() {
        assertEquals(
                "ALTER TABLE `landing`.`t_order` ADD COLUMN `c` VARCHAR(64)",
                DdlRewriter.rewrite(
                        mysql,
                        "ALTER TABLE `t_order` ADD COLUMN `c` VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("the name is rewritten when it is not quoted")
    void theNameThatIsNotQuoted() {
        assertEquals(
                "ALTER TABLE `landing`.`t_order` ADD COLUMN c VARCHAR(64)",
                DdlRewriter.rewrite(
                        mysql,
                        "ALTER TABLE t_order ADD COLUMN c VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("the qualified name is rewritten as well")
    void theQualifiedName() {
        assertEquals(
                "ALTER TABLE `landing`.`t_order` ADD COLUMN `c` VARCHAR(64)",
                DdlRewriter.rewrite(
                        mysql,
                        "ALTER TABLE `demo`.`t_order` ADD COLUMN `c` VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("the name of a column that is the name of the table is left alone")
    void theNameOfAColumn() {
        assertEquals(
                "ALTER TABLE `landing`.`t_order` ADD COLUMN `t_order` VARCHAR(64)",
                DdlRewriter.rewrite(
                        mysql,
                        "ALTER TABLE `t_order` ADD COLUMN `t_order` VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("a statement that does not name the table is left alone")
    void aStatementThatDoesNotNameTheTable() {
        assertEquals(
                "CREATE DATABASE `demo`",
                DdlRewriter.rewrite(mysql, "CREATE DATABASE `demo`", "demo", "", "landing", "t_order"));
    }

    @Test
    @DisplayName("the name of the table of the destination is used")
    void theNameOfTheDestination() {
        assertEquals(
                "ALTER TABLE `landing`.`t_order_v2` ADD COLUMN `c` INT",
                DdlRewriter.rewrite(
                        mysql, "ALTER TABLE `t_order` ADD COLUMN `c` INT", "demo", "t_order", "landing", "t_order_v2"));
    }

    @Test
    @DisplayName("a name that is quoted with double quotes is rewritten")
    void theNameThatIsQuotedWithDoubleQuotes() {
        assertEquals(
                "ALTER TABLE \"landing\".\"t_order\" ADD COLUMN \"c\" VARCHAR(64)",
                DdlRewriter.rewrite(
                        postgres,
                        "ALTER TABLE \"t_order\" ADD COLUMN \"c\" VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("a name that is qualified with double quotes is rewritten")
    void theQualifiedNameThatIsQuotedWithDoubleQuotes() {
        assertEquals(
                "ALTER TABLE \"landing\".\"t_order\" ADD COLUMN \"c\" VARCHAR(64)",
                DdlRewriter.rewrite(
                        postgres,
                        "ALTER TABLE \"demo\".\"t_order\" ADD COLUMN \"c\" VARCHAR(64)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("the name of the table of an index is rewritten")
    void theNameOfTheTableOfAnIndex() {
        assertEquals(
                "CREATE INDEX `idx_name` ON `landing`.`t_order` (`name`)",
                DdlRewriter.rewrite(
                        mysql,
                        "CREATE INDEX `idx_name` ON `t_order` (`name`)",
                        "demo",
                        "t_order",
                        "landing",
                        "t_order"));
    }

    @Test
    @DisplayName("the tables of a rename are read")
    void theTablesOfARenameAreRead() {
        assertEquals(
                List.of(new DdlRewriter.RenamePair("t_a", "t_b"), new DdlRewriter.RenamePair("t_c", "t_d")),
                DdlRewriter.renamePairs("RENAME TABLE t_a TO t_b, t_c TO t_d"));
        // the name of the database is dropped: the destination has its own schema
        assertEquals(
                List.of(new DdlRewriter.RenamePair("t_a", "t_b")),
                DdlRewriter.renamePairs("RENAME TABLE `demo`.`t_a` TO `t_b`"));
        assertTrue(DdlRewriter.renamePairs("CREATE TABLE t (id INT)").isEmpty());
        assertTrue(DdlRewriter.renamePairs(null).isEmpty());
    }

    @Test
    @DisplayName("the names of the tables of a rename are rewritten")
    void theNamesOfARename() {
        // every name of the statement is rewritten, the old ones and the new ones: only the
        // first one used to be rewritten, so the destination renamed a table that was not there
        assertEquals(
                "RENAME TABLE `landing`.`t_a` TO `landing`.`t_b`, `landing`.`t_c` TO `landing`.`t_d`",
                DdlRewriter.rewriteRename(
                        mysql, "RENAME TABLE `t_a` TO `t_b`, `t_c` TO `t_d`", "landing", name -> name));
    }

    @Test
    @DisplayName("the names of the tables of a rename are mapped")
    void theNamesOfARenameAreMapped() {
        assertEquals(
                "RENAME TABLE `landing`.`p_t_a` TO `landing`.`p_t_b`, `landing`.`p_t_c` TO `landing`.`p_t_d`",
                DdlRewriter.rewriteRename(
                        mysql, "RENAME TABLE t_a TO t_b, t_c TO t_d", "landing", name -> "p_" + name));
    }

    @Test
    @DisplayName("the names of the tables of a rename are rewritten with the quotes of the destination")
    void theNamesOfARenameOfPostgres() {
        assertEquals(
                "RENAME TABLE \"landing\".\"t_a\" TO \"landing\".\"t_b\"",
                DdlRewriter.rewriteRename(postgres, "RENAME TABLE t_a TO t_b", "landing", name -> name));
    }

    @Test
    @DisplayName("what follows the tables of a rename is kept")
    void theEndOfARenameIsKept() {
        assertEquals(
                "RENAME TABLE `landing`.`t_a` TO `landing`.`t_b`;",
                DdlRewriter.rewriteRename(mysql, "RENAME TABLE t_a TO t_b;", "landing", name -> name));
    }
}
