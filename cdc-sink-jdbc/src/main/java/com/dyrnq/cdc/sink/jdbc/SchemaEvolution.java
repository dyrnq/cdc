package com.dyrnq.cdc.sink.jdbc;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.ColumnSchema;
import com.dyrnq.cdc.model.TableSchemaInfo;

/**
 * The evolution of the schema of the destination.
 *
 * <p>The rules are the ones of the Debezium JDBC sink, with one addition: a column whose type is
 * too narrow is <b>widened</b> when that can be done without losing anything.
 *
 * <table border="1">
 *   <caption>The rules</caption>
 *   <tr><th>The source</th><th>The destination</th><th>What happens</th></tr>
 *   <tr><td>a new column</td><td>the column is missing</td><td>the column is added (nullable,
 *       without a default)</td></tr>
 *   <tr><td>a wider column</td><td>the column is narrower</td><td>the column is widened (a longer
 *       text, a bigger integer, a decimal with more precision, more fractional seconds)</td></tr>
 *   <tr><td>a different type</td><td>the column has another type</td><td>nothing: a lossy
 *       conversion is never done automatically, the difference is reported in the log</td></tr>
 *   <tr><td>a narrower column</td><td>the column is wider</td><td>nothing: the value fits</td></tr>
 * </table>
 */
public class SchemaEvolution {

    private static final Logger LOG = Logger.getLogger(SchemaEvolution.class.getName());

    /**
     * The families of the integers, from the narrowest to the widest.
     */
    private static final List<String> INTEGERS =
            List.of(ColumnSchema.TINYINT, ColumnSchema.SMALLINT, ColumnSchema.INT, ColumnSchema.BIGINT);

    private final JdbcDialect dialect;

    private final JdbcSinkOptions options;

    public SchemaEvolution(JdbcDialect dialect, JdbcSinkOptions options) {
        this.dialect = dialect;
        this.options = options;
    }

    /**
     * Synchronizes the table of the destination with the schema of the source.
     *
     * @param connection the connection to the destination
     * @param table      the table of the destination
     * @param source     the schema of the source
     * @throws SQLException when a statement fails
     */
    public void sync(Connection connection, DestTable table, TableSchemaInfo source) throws SQLException {
        if (source == null || source.isEmpty() || !options.schemaEvolution()) {
            return;
        }
        for (ColumnSchema column : source.columns()) {
            ColumnSchema target = table.column(column.name());
            if (target == null) {
                addColumn(connection, table, column);
                continue;
            }
            ColumnSchema widened = widening(target, column);
            if (widened != null) {
                alterColumn(connection, table, widened);
                continue;
            }
            if (!fits(target, column)) {
                LOG.warning("The column " + column.name() + " of " + table.qualifiedName() + " has the type "
                        + target.type() + ", the source has the type " + column.type()
                        + ": the type of the destination is kept (a lossy conversion is never done"
                        + " automatically).");
            }
        }
    }

    /**
     * Adds a column that is missing in the destination.
     *
     * <p>The column is added <b>nullable and without a default</b>, the way the rules of the
     * evolution say it is added: a column that cannot be null cannot be added to a table that
     * already has rows (PostgreSQL refuses it), and the rows that are already there have no value
     * for it anyway. MySQL accepts such a column and invents a value for the rows that are
     * already there (the implicit default of the type); a null says the same thing without
     * inventing anything.
     *
     * @param connection the connection to the destination
     * @param table      the table of the destination
     * @param column     the column of the source
     * @throws SQLException when the statement fails
     */
    private void addColumn(Connection connection, DestTable table, ColumnSchema column) throws SQLException {
        String sql = dialect.addColumnSql(table.qualifiedName(), nullable(column));
        LOG.info("The column " + column.name() + " is missing in " + table.qualifiedName() + ", it is added: " + sql);
        execute(connection, sql);
    }

    /**
     * The definition of a column that is added to the table of the destination.
     *
     * @param column the column of the source
     * @return the column, nullable
     */
    private static ColumnSchema nullable(ColumnSchema column) {
        return new ColumnSchema(
                column.name(),
                column.type(),
                column.length(),
                column.precision(),
                column.scale(),
                column.fsp(),
                true,
                column.primaryKey(),
                column.unsigned());
    }

    /**
     * Widens a column of the destination.
     *
     * @param connection the connection to the destination
     * @param table      the table of the destination
     * @param column     the column, with its new type
     * @throws SQLException when the statement fails
     */
    private void alterColumn(Connection connection, DestTable table, ColumnSchema column) throws SQLException {
        String sql = dialect.alterColumnTypeSql(table.qualifiedName(), column);
        LOG.info("The column " + column.name() + " of " + table.qualifiedName() + " is widened: " + sql);
        execute(connection, sql);
    }

    /**
     * The type a column of the destination has to be widened to, or {@code null} when it does not
     * have to be widened.
     *
     * @param target the column of the destination
     * @param source the column of the source
     * @return the new definition of the column, {@code null} when nothing has to be changed
     */
    public static ColumnSchema widening(ColumnSchema target, ColumnSchema source) {
        String targetFamily = target.type();
        String sourceFamily = source.type();
        if (targetFamily.equals(sourceFamily)) {
            switch (targetFamily) {
                case ColumnSchema.CHAR:
                case ColumnSchema.VARCHAR:
                    return source.length() > target.length() ? widen(target, source) : null;
                case ColumnSchema.DECIMAL: {
                    int precision = Math.max(target.precision(), source.precision());
                    int scale = Math.max(target.scale(), source.scale());
                    if (precision != target.precision() || scale != target.scale()) {
                        return widen(
                                target,
                                new ColumnSchema(
                                        source.name(),
                                        sourceFamily,
                                        source.length(),
                                        precision,
                                        scale,
                                        source.fsp(),
                                        target.nullable(),
                                        false,
                                        source.unsigned()));
                    }
                    return null;
                }
                case ColumnSchema.DATETIME:
                case ColumnSchema.TIME:
                    return source.fsp() > target.fsp() ? widen(target, source) : null;
                case ColumnSchema.BLOB:
                    return source.length() > target.length() ? widen(target, source) : null;
                case ColumnSchema.TINYINT:
                case ColumnSchema.SMALLINT:
                case ColumnSchema.INT:
                case ColumnSchema.BIGINT:
                    // an unsigned column needs a wider type than a signed one
                    return source.unsigned() != target.unsigned() ? widen(target, source) : null;
                default:
                    return null;
            }
        }
        int targetRank = INTEGERS.indexOf(targetFamily);
        int sourceRank = INTEGERS.indexOf(sourceFamily);
        if (targetRank >= 0 && sourceRank > targetRank) {
            // an integer can always be widened into a bigger integer
            return widen(target, source);
        }
        if (ColumnSchema.FLOAT.equals(targetFamily) && ColumnSchema.DOUBLE.equals(sourceFamily)) {
            return widen(target, source);
        }
        return null;
    }

    /**
     * Builds the new definition of a column: the type of the source, the nullability of the
     * destination.
     *
     * @param target the column of the destination
     * @param source the column of the source (or its new definition)
     * @return the new definition
     */
    private static ColumnSchema widen(ColumnSchema target, ColumnSchema source) {
        return new ColumnSchema(
                target.name(),
                source.type(),
                source.length(),
                source.precision(),
                source.scale(),
                source.fsp(),
                target.nullable(),
                false,
                source.unsigned());
    }

    /**
     * Whether the value of the source fits into the column of the destination without a change.
     *
     * @param target the column of the destination
     * @param source the column of the source
     * @return whether the value fits
     */
    public static boolean fits(ColumnSchema target, ColumnSchema source) {
        String targetFamily = target.type();
        String sourceFamily = source.type();
        if (targetFamily.equals(sourceFamily)) {
            return true;
        }
        if (ColumnSchema.TEXT.equals(targetFamily) && isText(sourceFamily)) {
            return true;
        }
        if (ColumnSchema.VARCHAR.equals(targetFamily) && ColumnSchema.CHAR.equals(sourceFamily)) {
            return source.length() <= target.length();
        }
        if (ColumnSchema.DECIMAL.equals(targetFamily) && isInteger(sourceFamily)) {
            return true;
        }
        if (ColumnSchema.DOUBLE.equals(targetFamily)
                && (isInteger(sourceFamily) || ColumnSchema.FLOAT.equals(sourceFamily))) {
            return true;
        }
        if (ColumnSchema.BLOB.equals(targetFamily) && ColumnSchema.BLOB.equals(sourceFamily)) {
            return true;
        }
        if (ColumnSchema.BOOLEAN.equals(targetFamily) && isBoolean(sourceFamily)) {
            // a boolean of the destination holds the 0 / 1 of a TINYINT(1) or of a BIT(1)
            return true;
        }
        return false;
    }

    /**
     * @param family a type family
     * @return whether the family holds a 0 / 1
     */
    private static boolean isBoolean(String family) {
        return ColumnSchema.TINYINT.equals(family) || ColumnSchema.BIT.equals(family);
    }

    /**
     * @param family a type family
     * @return whether it is a family of text
     */
    private static boolean isText(String family) {
        return ColumnSchema.CHAR.equals(family)
                || ColumnSchema.VARCHAR.equals(family)
                || ColumnSchema.TEXT.equals(family)
                || ColumnSchema.ENUM.equals(family)
                || ColumnSchema.SET.equals(family);
    }

    /**
     * @param family a type family
     * @return whether it is a family of integers
     */
    private static boolean isInteger(String family) {
        return INTEGERS.contains(family);
    }

    /**
     * Executes a statement of the DDL.
     *
     * @param connection the connection to the destination
     * @param sql        the statement
     * @throws SQLException when the statement fails
     */
    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            LOG.log(Level.WARNING, "The statement failed: " + sql, e);
            throw e;
        }
    }
}
