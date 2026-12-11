package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.ColumnSchema;

/**
 * The renames of the tables of the destination.
 *
 * <p>A rename of the source is published on the topic of the <b>old</b> name of the table, and
 * the rows of the <b>new</b> name are published on the topic of the new name. The sink reads the
 * topics in any order, so the table of the new name may be in the destination before the rename
 * is read:
 *
 * <ol>
 *     <li>the sink reads the rows of the new name first: it creates the table of the new name out
 *         of the schema of the row;</li>
 *     <li>the sink reads the rename afterwards: the table of the new name is there already, and
 *         the rename of the old one fails ({@code Table 'x' already exists}).</li>
 * </ol>
 *
 * <p>The failure used to be swallowed: a table that exists is a failure that the sink reads as
 * "the DDL was applied already", so the rename was not applied and the destination held two
 * tables where the source holds one.
 *
 * <p>The tables of the destination are <b>reconciled</b> instead:
 *
 * <ul>
 *     <li>the table of the new name is not in the destination: the rename is applied as it is;</li>
 *     <li>the table of the new name is there and the table of the old name is not: the rename was
 *         applied already (the batch was written again after the destination was down) or the
 *         table of the old name had no row in the destination, and nothing is done;</li>
 *     <li>both are there: the rows of the old table are copied into the table of the new name and
 *         the table of the old name is dropped. The rows of the new name are the newer ones (they
 *         were written after the rename), so they win when the two tables have a row with the same
 *         key.</li>
 * </ul>
 *
 * <p>A rename that names several tables at a time is a statement of its own for MySQL, and it is
 * atomic: the tables are renamed one after the other, and none of them is renamed when one of the
 * renames fails. A pair whose new name is the old name of another pair of the same statement is
 * therefore left to the statement (a table that takes the name of another one), and only the pairs
 * that stand on their own are reconciled.
 *
 * <p>The statement renames the tables in the order it names them, and the table of the new name
 * of a pair has to be free when the pair is applied. The pairs are therefore applied in another
 * order when the statement names them in the wrong one: the pair that takes the name of another
 * table is applied first ({@code RENAME TABLE a TO b, b TO c} is applied as {@code RENAME TABLE
 * b TO c, a TO b}, otherwise the table {@code b} is in the way of its own rename).
 */
public class TableRenamer {

    private static final Logger LOG = Logger.getLogger(TableRenamer.class.getName());

    /**
     * The dialect of the destination.
     */
    private final JdbcDialect dialect;

    /**
     * @param dialect the dialect of the destination
     */
    public TableRenamer(JdbcDialect dialect) {
        this.dialect = dialect;
    }

    /**
     * Reconciles the tables of the destination and tells which renames are left to apply.
     *
     * <p>The tables are read before anything is done: the statement of MySQL renames all the
     * tables it names or none of them, so a rename that was applied already means that the whole
     * statement was applied, and the tables that would have been reconciled must not be touched
     * then.
     *
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param renames the tables that are renamed (the names of the destination)
     * @return the renames that are left: the tables that a statement has to rename
     * @throws SQLException when the tables cannot be read or the rows cannot be copied
     */
    public List<RenamePair> reconcile(Connection conn, String schema, List<RenamePair> renames) throws SQLException {
        if (renames == null || renames.isEmpty()) {
            return List.of();
        }
        Set<String> sources = new HashSet<>();
        for (RenamePair pair : renames) {
            sources.add(pair.oldTable());
        }
        Map<RenamePair, Tables> tables = new LinkedHashMap<>();
        for (RenamePair pair : renames) {
            tables.put(
                    pair,
                    new Tables(
                            DestTable.read(conn, dialect, schema, pair.oldTable()),
                            DestTable.read(conn, dialect, schema, pair.newTable())));
        }
        if (appliedAlready(tables)) {
            // None of the tables of the old names is in the destination and the table of a new name
            // is: the rename was applied already (the batch was written again after the
            // destination was down), or the tables of the old names had no row in the
            // destination. The statement renames all the tables it names or none of them, so
            // nothing is done.
            LOG.info("The rename was applied already: " + names(renames));
            return List.of();
        }
        List<RenamePair> pending = new ArrayList<>();
        Set<String> dropped = new HashSet<>();
        for (RenamePair pair : renames) {
            Tables state = tables.get(pair);
            if (state.applied()) {
                // The table of the old name is not in the destination and the table of the new name
                // is: there is nothing to rename.
                LOG.info("The rename of " + pair.oldTable() + " into " + pair.newTable() + " was applied already");
                continue;
            }
            if (sources.contains(pair.newTable())) {
                // The table of the new name is the table of the old name of another pair: the
                // statement renames the tables itself, and the rows of the two tables cannot be
                // merged (they are the rows of two different tables of the source).
                pending.add(pair);
                continue;
            }
            if (!state.reconciled()) {
                // The table of the new name is not in the destination: the rename is applied as it
                // is.
                pending.add(pair);
                continue;
            }
            // The table of the new name is in the destination and the table of the old name is too:
            // the rows of the new name were landed before the rename was read (they travel on
            // another topic). The rows of the old table are copied into the table of the new name,
            // and the table of the old name is dropped.
            copyRows(conn, schema, state.source(), state.target());
            dropTable(conn, schema, pair.oldTable());
            dropped.add(pair.oldTable());
        }
        return order(pending, occupied(tables, dropped));
    }

    /**
     * Whether the whole statement was applied already.
     *
     * <p>None of the tables of the old names is in the destination and the table of a new name is:
     * the statement renames all the tables it names or none of them, so the tables of the old
     * names are gone because the statement was applied (the batch was written again after the
     * destination was down) or because they had no row in the destination.
     *
     * @param tables the tables of the renames in the destination
     * @return whether the statement was applied already
     */
    private boolean appliedAlready(Map<RenamePair, Tables> tables) {
        boolean source = false;
        boolean target = false;
        for (Tables state : tables.values()) {
            source = source || state.source() != null;
            target = target || state.target() != null;
        }
        return !source && target;
    }

    /**
     * The names of the tables that are in the destination.
     *
     * <p>The tables of the old names that the reconciliation dropped are not there any more, and
     * the names they freed are free.
     *
     * @param tables  the tables of the renames in the destination
     * @param dropped the names of the tables that the reconciliation dropped
     * @return the names of the tables that are in the destination
     */
    private Set<String> occupied(Map<RenamePair, Tables> tables, Set<String> dropped) {
        Set<String> occupied = new HashSet<>();
        for (Map.Entry<RenamePair, Tables> entry : tables.entrySet()) {
            RenamePair pair = entry.getKey();
            Tables state = entry.getValue();
            if (state.source() != null && !dropped.contains(pair.oldTable())) {
                occupied.add(pair.oldTable());
            }
            if (state.target() != null && !dropped.contains(pair.newTable())) {
                occupied.add(pair.newTable());
            }
        }
        return occupied;
    }

    /**
     * Orders the renames that are left, so that every table of the new name is free when its pair
     * is applied.
     *
     * <p>The statement renames the tables in the order it names them, and the table of the new
     * name of a pair has to be free when the pair is applied. The pair that takes the name of
     * another table is therefore applied first: the table of that name is moved away, and the name
     * is free for the pair that takes it.
     *
     * @param pending  the renames that are left
     * @param occupied the names of the tables that are in the destination
     * @return the renames that are left, in the order they have to be applied
     */
    private List<RenamePair> order(List<RenamePair> pending, Set<String> occupied) {
        List<RenamePair> ordered = new ArrayList<>();
        List<RenamePair> rest = new ArrayList<>(pending);
        while (!rest.isEmpty()) {
            RenamePair chosen = null;
            for (RenamePair pair : rest) {
                if (!occupied.contains(pair.newTable())) {
                    chosen = pair;
                    break;
                }
            }
            if (chosen == null) {
                // No table of the statement can be renamed on its own: the statement is applied as
                // it is.
                ordered.addAll(rest);
                break;
            }
            rest.remove(chosen);
            ordered.add(chosen);
            // The table of the old name is gone and the table of the new name is there.
            occupied.remove(chosen.oldTable());
            occupied.add(chosen.newTable());
        }
        return ordered;
    }

    /**
     * The names of the tables of a rename.
     *
     * @param renames the renames
     * @return the names of the tables
     */
    private String names(List<RenamePair> renames) {
        StringBuilder sb = new StringBuilder();
        for (RenamePair pair : renames) {
            if (sb.length() > 0) {
                sb.append(", ");
            }
            sb.append(pair.oldTable()).append(" into ").append(pair.newTable());
        }
        return sb.toString();
    }

    /**
     * The two tables of a rename in the destination.
     *
     * @param source the table of the old name
     * @param target the table of the new name
     */
    private record Tables(DestTable source, DestTable target) {

        /**
         * Whether both tables are in the destination: the rows of the new name were landed before
         * the rename was read.
         *
         * @return whether the tables have to be reconciled
         */
        boolean reconciled() {
            return source != null && target != null;
        }

        /**
         * Whether the table of the new name is in the destination and the table of the old name is
         * not: the rename was applied already.
         *
         * @return whether the rename was applied already
         */
        boolean applied() {
            return source == null && target != null;
        }
    }

    /**
     * Copies the rows of a table of the destination into another one.
     *
     * <p>The rows that are in the target already are not overwritten: they are the rows of the
     * new name of the table, they were written after the rename, and they are the newer ones.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param source the table the rows are copied from
     * @param target the table the rows are copied into
     * @throws SQLException when the rows cannot be copied
     */
    private void copyRows(Connection conn, String schema, DestTable source, DestTable target) throws SQLException {
        List<String> columns = new ArrayList<>();
        for (ColumnSchema column : target.columns()) {
            if (source.column(column.name()) != null) {
                columns.add(column.name());
            }
        }
        if (columns.isEmpty()) {
            LOG.warning("The tables " + source.qualifiedName() + " and " + target.qualifiedName()
                    + " have no column in common, the rows of the first one are not copied");
            return;
        }
        // The conflict target of the merge is the key of the destination: the table has no primary
        // key when the table of the source has none either, and the technical key column takes
        // its place then.
        List<String> keys = target.primaryKeys().isEmpty() ? List.of(JdbcSinkOptions.KEY_COLUMN) : target.primaryKeys();
        String sql = dialect.mergeRowsSql(schema, target.table(), source.table(), columns, keys);
        LOG.info("The rows of " + source.qualifiedName() + " are copied into " + target.qualifiedName() + ": " + sql);
        JdbcSinkWriter.execute(conn, sql);
    }

    /**
     * Drops a table of the destination.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param table  the name of the table
     * @throws SQLException when the table cannot be dropped
     */
    private void dropTable(Connection conn, String schema, String table) throws SQLException {
        String sql = "DROP TABLE IF EXISTS " + dialect.qualifiedName(schema, table);
        LOG.info("The table " + schema + "." + table + " is dropped: " + sql);
        JdbcSinkWriter.execute(conn, sql);
    }
}
