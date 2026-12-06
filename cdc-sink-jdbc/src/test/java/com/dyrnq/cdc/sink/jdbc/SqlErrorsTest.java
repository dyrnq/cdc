package com.dyrnq.cdc.sink.jdbc;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the classification of the failures of the destination.
 *
 * <p>The classification decides whether a change is retried or put aside: a failure that is
 * permanent must never be retried for ever (the partition would wait for ever), and a failure
 * that is transient must never be skipped (a row would be lost).
 */
class SqlErrorsTest {

    @Test
    @DisplayName("a value that does not fit the destination is a permanent failure")
    void aValueThatDoesNotFit() {
        // MySQL: the code of the error is 1406, the state is the generic one of MySQL
        assertTrue(SqlErrors.isPermanent(new SQLException("Data too long for column 'name'", "S1000", 1406)));
        // PostgreSQL: the state is the one of the standard
        assertTrue(
                SqlErrors.isPermanent(new SQLException("value too long for type character varying(64)", "22001", 0)));
    }

    @Test
    @DisplayName("a broken constraint is a permanent failure")
    void aBrokenConstraint() {
        // a duplicate of a unique key
        assertTrue(SqlErrors.isPermanent(new SQLException("Duplicate entry '1' for key 'PRIMARY'", "S1000", 1062)));
        // a null in a column that cannot be null
        assertTrue(SqlErrors.isPermanent(new SQLException("Column 'name' cannot be null", "S1000", 1048)));
        // the same thing, told by the state of PostgreSQL
        assertTrue(SqlErrors.isPermanent(new SQLException("duplicate key value", "23505", 0)));
        assertTrue(SqlErrors.isPermanent(new SQLException("null value in column", "23502", 0)));
    }

    @Test
    @DisplayName("a statement that is wrong is a permanent failure")
    void aWrongStatement() {
        // a column that does not exist
        assertTrue(SqlErrors.isPermanent(new SQLException("Unknown column 'x'", "S1000", 1054)));
        // a table that does not exist
        assertTrue(SqlErrors.isPermanent(new SQLException("Table 'demo.t' doesn't exist", "S1000", 1146)));
        // the state of PostgreSQL
        assertTrue(SqlErrors.isPermanent(new SQLException("relation does not exist", "42P01", 0)));
    }

    @Test
    @DisplayName("a schema that does not exist is a permanent failure")
    void aSchemaThatDoesNotExist() {
        // PostgreSQL: the schema of the destination is not there. Waiting for it does not help:
        // the sink creates it, or it fails for good.
        assertTrue(SqlErrors.isPermanent(new SQLException("schema \"landing\" does not exist", "3F000", 0)));
        // MySQL: the database of the destination is not there
        assertTrue(SqlErrors.isPermanent(new SQLException("Unknown database 'landing'", "S1000", 1049)));
    }

    @Test
    @DisplayName("a destination that is busy is a transient failure")
    void aBusyDestination() {
        // a deadlock
        assertFalse(SqlErrors.isPermanent(new SQLException("Deadlock found", "S1000", 1213)));
        // a lock that is waited for too long
        assertFalse(SqlErrors.isPermanent(new SQLException("Lock wait timeout", "S1000", 1205)));
        // the server is gone
        assertFalse(SqlErrors.isPermanent(new SQLException("Server shutdown in progress", "S1000", 1053)));
        // the state of PostgreSQL: a serialization failure
        assertFalse(SqlErrors.isPermanent(new SQLException("could not serialize access", "40001", 0)));
    }

    @Test
    @DisplayName("a broken connection is a transient failure")
    void aBrokenConnection() {
        assertFalse(SqlErrors.isPermanent(new SQLException("Communications link failure", "08S01", 0)));
        assertFalse(SqlErrors.isPermanent(new SQLException("Connection refused", "S1000", 2002)));
        assertFalse(SqlErrors.isPermanent(new SQLException("Server shutdown in progress", "S1000", 1053)));
    }

    @Test
    @DisplayName("a failure that is not known is a transient one")
    void anUnknownFailure() {
        // the sink waits for the destination instead of losing a change
        assertFalse(SqlErrors.isPermanent(new SQLException("something else", "S1000", 9999)));
        assertFalse(SqlErrors.isPermanent(new SQLException("something else", null, 0)));
        assertFalse(SqlErrors.isPermanent(null));
    }

    @Test
    @DisplayName("an object that is already there is not a failure")
    void anObjectThatIsAlreadyThere() {
        // MySQL: a table that exists, a column that exists, an index that exists
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("Table 't_order' already exists", "42S01", 1050)));
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("Duplicate column name 'name'", "S1000", 1060)));
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("Duplicate key name 'idx_name'", "S1000", 1061)));
        // PostgreSQL: the state tells it
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("relation already exists", "42P07", 0)));
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("column already exists", "42701", 0)));
        assertTrue(SqlErrors.isAlreadyApplied(new SQLException("object already exists", "42710", 0)));
    }

    @Test
    @DisplayName("a failure that is not about an object that is already there is not one")
    void aFailureThatIsNotAboutAnObjectThatIsAlreadyThere() {
        assertFalse(SqlErrors.isAlreadyApplied(new SQLException("Data too long for column 'name'", "S1000", 1406)));
        assertFalse(SqlErrors.isAlreadyApplied(new SQLException("Table 'demo.t' doesn't exist", "S1000", 1146)));
        assertFalse(SqlErrors.isAlreadyApplied(new SQLException("syntax error", "42601", 0)));
        assertFalse(SqlErrors.isAlreadyApplied(null));
    }
}
