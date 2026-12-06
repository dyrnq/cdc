package com.dyrnq.cdc.sink.jdbc;

import java.sql.SQLException;
import java.util.Set;

/**
 * Tells a failure that is permanent from a failure that is transient.
 *
 * <p>The two kinds of failures need two different behaviours:
 *
 * <ul>
 *     <li>a failure that is <b>transient</b> (the destination is down, a lock is held, a deadlock)
 *         is retried: it can succeed the next time, and the data must not be lost;</li>
 *     <li>a failure that is <b>permanent</b> (the value is too long, the constraint is broken, the
 *         column does not exist) fails in the same way on every attempt: retrying it blocks the
 *         partition for ever, so the change has to be put aside.</li>
 * </ul>
 *
 * <p>The classification is made out of the SQLState first: it is the standard of SQL, and both
 * databases fill it in. The classes that are used here are:
 *
 * <ul>
 *     <li>{@code 08} — the connection (the network is broken, the server is gone): transient;</li>
 *     <li>{@code 22} — the data (a value that does not fit, a number that is out of range):
 *         permanent;</li>
 *     <li>{@code 23} — the integrity constraints (a duplicate key, a null that is not allowed):
 *         permanent;</li>
 *     <li>{@code 40} — the transaction (a deadlock, a serialization failure): transient;</li>
 *     <li>{@code 42} — the syntax and the access rights (a table that does not exist, a statement
 *         that is wrong): permanent;</li>
 *     <li>{@code 3F} — the schema (the schema of the destination does not exist): permanent;</li>
 *     <li>{@code 53}, {@code 57}, {@code 58} — the resources, the operator and the system:
 *         transient.</li>
 * </ul>
 *
 * <p>MySQL answers with the SQLState {@code S1000} for most of its errors, so the code of the
 * error is used as well. A failure that is not known is <b>transient</b>: the sink waits for the
 * destination instead of losing a change.
 */
public final class SqlErrors {

    /**
     * The codes of MySQL that are permanent: the change does not fit the destination.
     */
    private static final Set<Integer> PERMANENT_MYSQL = Set.of(
            // a duplicate of a unique key
            1062,
            // a column that cannot be null
            1048,
            // a value that is too long for the column
            1406,
            // a column that does not exist
            1054,
            // a table that does not exist
            1146,
            // a database that does not exist
            1049,
            // a statement that is wrong
            1064,
            // a column that is ambiguous
            1052,
            // a number of columns that does not match
            1136,
            // a string that is not valid for the column
            1366,
            // a value that is out of range
            1264,
            // a value that is truncated
            1292,
            // a date that is not valid
            1367,
            // a row that is too long
            1438,
            // a foreign key that cannot be added
            1216,
            // a parent row that cannot be removed
            1217,
            // a row that is referenced by a foreign key
            1451,
            // a parent row that does not exist
            1452,
            // a value that is out of range
            1690,
            // a table that exists
            1050,
            // a table that does not exist
            1051,
            // a constraint that is broken
            3819,
            // an inconsistent generated column
            4025);

    /**
     * The codes of MySQL that are transient: the destination is busy or gone.
     */
    private static final Set<Integer> TRANSIENT_MYSQL = Set.of(
            // a deadlock
            1213,
            // a lock that is waited for too long
            1205,
            // too many connections
            1040,
            // the server is gone
            2006,
            // the connection cannot be established
            2002,
            // the host cannot be reached
            2003,
            // the connection was lost
            2013,
            // the command is unknown (the connection is not a Redis one)
            1047,
            // the server is shutting down
            1077,
            // the packet was aborted
            1152,
            // the network read failed
            1158,
            // the network write failed
            1159);

    /**
     * The codes of MySQL that mean that the object of the statement is already there.
     *
     * <p>They are the failures of a statement that cannot be applied twice: a table that is
     * created, a column that is added, an index that is created.
     */
    private static final Set<Integer> ALREADY_APPLIED_MYSQL = Set.of(
            // a table that exists
            1050,
            // a column that exists
            1060,
            // an index that exists
            1061,
            // a foreign key that exists
            1826);

    /**
     * The SQLStates that are permanent, whatever the class they belong to.
     *
     * <p>The class of a SQLState tells a lot, but not everything: the class {@code 3F} of
     * PostgreSQL ({@code 3F000}, the schema does not exist) is not a failure that a retry can
     * fix, and it is not a failure of the syntax either.
     */
    private static final Set<String> PERMANENT_STATES = Set.of(
            // the schema of the destination does not exist
            "3F000");

    /**
     * The SQLStates of PostgreSQL that mean that the object of the statement is already there.
     */
    private static final Set<String> ALREADY_APPLIED_STATES = Set.of(
            // a table that exists
            "42P07",
            // a column that exists
            "42701",
            // an object that exists (an index, a constraint)
            "42710");

    /**
     * The codes of MySQL that mean that a unique key is broken.
     */
    private static final Set<Integer> DUPLICATE_MYSQL = Set.of(
            // a duplicate of a unique key
            1062);

    /**
     * The SQLStates that mean that a unique key is broken.
     */
    private static final Set<String> DUPLICATE_STATES = Set.of(
            // a unique constraint is broken
            "23505");

    private SqlErrors() {
        // the class is a helper, it is not instantiated
    }

    /**
     * Tells whether a failure is permanent.
     *
     * @param failure the failure of the destination
     * @return whether the change will never land
     */
    public static boolean isPermanent(SQLException failure) {
        if (failure == null) {
            return false;
        }
        Boolean byState = bySqlState(failure.getSQLState());
        if (byState != null) {
            return byState;
        }
        return byErrorCode(failure.getErrorCode());
    }

    /**
     * Classifies a failure by its SQLState.
     *
     * @param state the SQLState of the failure
     * @return whether the failure is permanent, {@code null} when the state does not tell
     */
    private static Boolean bySqlState(String state) {
        if (state == null || state.length() < 2) {
            return null;
        }
        if (PERMANENT_STATES.contains(state)) {
            return Boolean.TRUE;
        }
        switch (state.substring(0, 2)) {
            case "08":
                // the connection
                return Boolean.FALSE;
            case "22":
                // the data
                return Boolean.TRUE;
            case "23":
                // the integrity constraints
                return Boolean.TRUE;
            case "40":
                // the transaction (a deadlock, a serialization failure)
                return Boolean.FALSE;
            case "42":
                // the syntax and the access rights
                return Boolean.TRUE;
            case "53":
                // not enough resources
                return Boolean.FALSE;
            case "57":
                // the operator cancelled the statement
                return Boolean.FALSE;
            case "58":
                // the error of the system
                return Boolean.FALSE;
            default:
                // the state does not tell (MySQL answers with S1000 for most of its errors)
                return null;
        }
    }

    /**
     * Classifies a failure by the code of the error (the code of MySQL).
     *
     * @param code the code of the error
     * @return whether the failure is permanent
     */
    private static boolean byErrorCode(int code) {
        if (PERMANENT_MYSQL.contains(code)) {
            return true;
        }
        if (TRANSIENT_MYSQL.contains(code)) {
            return false;
        }
        // an error that is not known is a transient one: the sink waits for the destination
        // instead of losing a change
        return false;
    }

    /**
     * Tells whether the failure means that the statement was applied already.
     *
     * <p>A DDL is applied again when the batch it belongs to is written again (the destination
     * was down, for instance). A statement that creates something cannot be applied twice, so
     * the failure of the second attempt does not mean that the DDL was not applied: it means
     * that it was.
     *
     * @param failure the failure of the destination
     * @return whether the statement was applied already
     */
    public static boolean isAlreadyApplied(SQLException failure) {
        if (failure == null) {
            return false;
        }
        String state = failure.getSQLState();
        if (state != null && ALREADY_APPLIED_STATES.contains(state)) {
            return true;
        }
        return ALREADY_APPLIED_MYSQL.contains(failure.getErrorCode());
    }

    /**
     * Tells whether the failure means that a unique key is broken.
     *
     * <p>It is the failure of an insert that hits a unique key of the destination. The sink
     * needs to tell it from the other permanent failures: a row that hits the conflict target
     * is already in the destination, a row that hits another unique key is not, and it cannot be
     * written.
     *
     * @param failure the failure of the destination
     * @return whether a unique key is broken
     */
    public static boolean isDuplicateKey(SQLException failure) {
        if (failure == null) {
            return false;
        }
        String state = failure.getSQLState();
        if (state != null && DUPLICATE_STATES.contains(state)) {
            return true;
        }
        return DUPLICATE_MYSQL.contains(failure.getErrorCode());
    }
}
