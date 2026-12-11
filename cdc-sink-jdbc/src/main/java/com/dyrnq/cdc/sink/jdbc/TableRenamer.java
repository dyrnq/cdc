package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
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
 *         applied already (the batch was written again after the destination was down), and
 *         nothing is done;</li>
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
     * @param conn    the connection to the destination
     * @param schema  the schema of the destination
     * @param renames the tables that are renamed (the names of the destination)
     * @return the renames that are left: the tables that a statement has to rename
     * @throws SQLException when the tables cannot be read or the rows cannot be copied
     */
    public List<RenamePair> reconcile(Connection conn, String schema, List<RenamePair> renames) throws SQLException {
        Set<String> sources = new HashSet<>();
        for (RenamePair pair : renames) {
            sources.add(pair.oldTable());
        }
        List<RenamePair> pending = new ArrayList<>();
        for (RenamePair pair : renames) {
            if (sources.contains(pair.newTable())) {
                // The table of the new name is the table of the old name of another pair: the
                // statement renames the tables itself.
                pending.add(pair);
                continue;
            }
            if (!reconcileOne(conn, schema, pair)) {
                pending.add(pair);
            }
        }
        return pending;
    }

    /**
     * Reconciles the two tables of a rename.
     *
     * @param conn   the connection to the destination
     * @param schema the schema of the destination
     * @param pair   the tables that are renamed
     * @return whether the rename was applied (or was applied already)
     * @throws SQLException when the tables cannot be read or the rows cannot be copied
     */
    private boolean reconcileOne(Connection conn, String schema, RenamePair pair) throws SQLException {
        DestTable source = DestTable.read(conn, dialect, schema, pair.oldTable());
        DestTable target = DestTable.read(conn, dialect, schema, pair.newTable());
        if (target == null) {
            // The table of the new name is not in the destination: the rename is applied as it is.
            return false;
        }
        if (source == null) {
            // The table of the old name is not in the destination: the rename was applied already
            // (the batch was written again after the destination was down).
            LOG.info("The rename of " + pair.oldTable() + " into " + pair.newTable() + " was applied already");
            return true;
        }
        // The table of the new name is in the destination and the table of the old name is too:
        // the rows of the new name were landed before the rename was read (they travel on
        // another topic). The rows of the old table are copied into the table of the new name, and
        // the table of the old name is dropped.
        copyRows(conn, schema, source, target);
        dropTable(conn, schema, pair.oldTable());
        return true;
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
