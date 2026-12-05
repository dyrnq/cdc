package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link DdlDetector}.
 */
class DdlDetectorTest {

    @Test
    @DisplayName("detects the DDL statements")
    void detectsDdl() {
        assertTrue(DdlDetector.isDdl("CREATE TABLE t (id INT)"));
        assertTrue(DdlDetector.isDdl("ALTER TABLE demo.t_order ADD COLUMN extra VARCHAR(32)"));
        assertTrue(DdlDetector.isDdl("DROP TABLE demo.t_order"));
        assertTrue(DdlDetector.isDdl("TRUNCATE TABLE demo.t_order"));
        assertTrue(DdlDetector.isDdl("RENAME TABLE demo.a TO demo.b"));
        assertTrue(DdlDetector.isDdl("create table t (id int)"));
    }

    @Test
    @DisplayName("the DML and the transaction control statements are not a DDL")
    void rejectsNonDdl() {
        assertFalse(DdlDetector.isDdl("INSERT INTO t VALUES (1)"));
        assertFalse(DdlDetector.isDdl("UPDATE t SET a = 1"));
        assertFalse(DdlDetector.isDdl("DELETE FROM t"));
        assertFalse(DdlDetector.isDdl("BEGIN"));
        assertFalse(DdlDetector.isDdl("COMMIT"));
        assertFalse(DdlDetector.isDdl(""));
        assertFalse(DdlDetector.isDdl(null));
    }

    @Test
    @DisplayName("skips the leading comments")
    void stripsLeadingComments() {
        assertTrue(DdlDetector.isDdl("/* comment */ ALTER TABLE demo.t_order ADD COLUMN x INT"));
        assertTrue(DdlDetector.isDdl("-- comment\nDROP TABLE demo.t_order"));
        assertTrue(DdlDetector.isDdl("# comment\nCREATE TABLE t (id INT)"));
        assertFalse(DdlDetector.isDdl("-- only a comment\n"));
    }

    @Test
    @DisplayName("parses the target table of a DDL")
    void parsesTarget() {
        assertArrayEquals(
                new String[] {"demo", "t_order"},
                DdlDetector.targetOf("ALTER TABLE demo.t_order ADD COLUMN extra VARCHAR(32)"));
        assertArrayEquals(new String[] {"demo", "t_order"}, DdlDetector.targetOf("DROP TABLE IF EXISTS demo.t_order"));
        assertArrayEquals(
                new String[] {"demo", "t_order"}, DdlDetector.targetOf("CREATE TABLE demo.t_order (id BIGINT)"));
        assertArrayEquals(new String[] {"demo", "t_order"}, DdlDetector.targetOf("TRUNCATE TABLE demo.t_order"));
        assertArrayEquals(new String[] {"demo", "a"}, DdlDetector.targetOf("RENAME TABLE demo.a TO demo.b"));
    }

    @Test
    @DisplayName("the back quotes and the database name prefix")
    void parsesQuotedNames() {
        assertArrayEquals(
                new String[] {"demo", "t_order"},
                DdlDetector.targetOf("ALTER TABLE `demo`.`t_order` ADD COLUMN x INT"));
    }

    @Test
    @DisplayName("a quoted name is read as a whole: it may hold any character")
    void parsesQuotedNamesThatAreNotWords() {
        // a name that is not a word used to be cut at the first character that was not a word:
        // the DDL of the table `order-items` was published for the table `order`
        assertArrayEquals(
                new String[] {null, "order-items"}, DdlDetector.targetOf("CREATE TABLE `order-items` (id INT)"));
        assertArrayEquals(
                new String[] {null, "order-items"}, DdlDetector.targetOf("ALTER TABLE `order-items` ADD COLUMN x INT"));
        assertArrayEquals(new String[] {null, "my table"}, DdlDetector.targetOf("DROP TABLE `my table`"));
        assertArrayEquals(
                new String[] {"db-name", "order-items"},
                DdlDetector.targetOf("CREATE TABLE `db-name`.`order-items` (id INT)"));
        // a back quote inside a quoted name is escaped by doubling it
        assertArrayEquals(
                new String[] {null, "weird`name"}, DdlDetector.targetOf("CREATE TABLE `weird``name` (id INT)"));
        assertArrayEquals(
                new String[] {null, "order-items"},
                DdlDetector.targetOf("RENAME TABLE `order-items` TO `order-items-2`"));
    }

    @Test
    @DisplayName("an unquoted name stops at the first character that cannot be part of it")
    void parsesUnquotedNames() {
        // an unquoted identifier of MySQL holds no hyphen: the name stops there
        assertArrayEquals(new String[] {null, "order"}, DdlDetector.targetOf("CREATE TABLE order (id INT)"));
        assertArrayEquals(new String[] {null, "order"}, DdlDetector.targetOf("DROP TABLE order-items"));
    }

    @Test
    @DisplayName("the keyword TABLE of a TRUNCATE is optional")
    void parsesTruncateWithoutTheTableKeyword() {
        assertArrayEquals(new String[] {"demo", "t_order"}, DdlDetector.targetOf("TRUNCATE demo.t_order"));
        assertArrayEquals(new String[] {"demo", "t_order"}, DdlDetector.targetOf("TRUNCATE TABLE demo.t_order"));
    }

    @Test
    @DisplayName("the table of an index is named after the ON")
    void parsesTheTableOfAnIndex() {
        // the table of an index used to be lost: the DDL was published as a DDL of the database,
        // so the filters of the tables did not apply to it and the landing could not rewrite the
        // name of the table
        assertArrayEquals(new String[] {null, "t_order"}, DdlDetector.targetOf("CREATE INDEX idx_x ON t_order (a)"));
        assertArrayEquals(
                new String[] {"demo", "t_order"},
                DdlDetector.targetOf("CREATE UNIQUE INDEX idx_x ON demo.t_order (a)"));
        assertArrayEquals(new String[] {null, "t_order"}, DdlDetector.targetOf("DROP INDEX idx_x ON t_order"));
        assertArrayEquals(
                new String[] {"demo", "t_order"},
                DdlDetector.targetOf("CREATE FULLTEXT INDEX idx_x ON demo.t_order (a)"));
        // the name of the index may be quoted, and so may the name of the table
        assertArrayEquals(
                new String[] {null, "order-items"}, DdlDetector.targetOf("CREATE INDEX `my idx` ON `order-items` (a)"));
    }

    @Test
    @DisplayName("a DDL that names no table at all has no target")
    void parsesNoTableForTheOtherDdl() {
        // a view and a user are not tables: they stay DDLs of the database
        assertNull(DdlDetector.targetOf("CREATE VIEW v AS SELECT 1"));
        assertNull(DdlDetector.targetOf("CREATE USER 'x'@'%'"));
    }

    @Test
    @DisplayName("the database name is null when only the table name is given")
    void parsesTableOnly() {
        String[] target = DdlDetector.targetOf("DROP TABLE t_order");
        assertNull(target[0]);
        assertArrayEquals(new String[] {null, "t_order"}, target);
    }

    @Test
    @DisplayName("returns null when the target table cannot be parsed")
    void targetNotFound() {
        assertNull(DdlDetector.targetOf("CREATE USER 'x'@'%'"));
        assertNull(DdlDetector.targetOf(null));
    }

    @Test
    @DisplayName("a database level DDL parses into a database name and an empty table name")
    void parsesDatabaseLevelDdl() {
        assertArrayEquals(new String[] {"demo", ""}, DdlDetector.targetOf("CREATE DATABASE demo"));
        assertArrayEquals(new String[] {"demo", ""}, DdlDetector.targetOf("DROP DATABASE IF EXISTS `demo`"));
    }

    @Test
    @DisplayName("normalization: squeezes the whitespace and lowercases")
    void normalizes() {
        assertEquals(
                "alter table demo.t_order add column x int",
                DdlDetector.normalize("ALTER   TABLE demo.t_order\n  ADD COLUMN x INT"));
    }
}
