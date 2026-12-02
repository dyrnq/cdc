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
