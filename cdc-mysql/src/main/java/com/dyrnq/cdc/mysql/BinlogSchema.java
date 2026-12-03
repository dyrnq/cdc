package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;

/**
 * The schema of a table as the <b>binlog</b> describes it.
 *
 * <p>The column names of a row are not in the binlog unless the server runs with
 * {@code binlog_row_metadata=FULL}. With that setting the TABLE_MAP event carries the names, the
 * signedness, the nullability and the primary key <b>of the position of the event</b>, and that is
 * exactly what a capture that resumes before a DDL needs: the JDBC metadata only knows the schema
 * of the table <i>now</i>, so the two differ as soon as a DDL ran while the capture was not
 * reading - the rows of that window would be decoded against the wrong column set and the schema
 * guard would drop them (the data is lost, the offset moves past them).
 *
 * <p>The <b>types</b> (the size, the precision, the scale, the values of an enum) are still taken
 * from the JDBC: the binlog carries the type of a column but not its declaration. Every column of
 * the binlog therefore has to exist in the schema of the JDBC - if one of them does not, the
 * schema cannot be rebuilt (the column was dropped after the position and its type is unknown)
 * and the caller falls back to the schema guard.
 */
public final class BinlogSchema {

    private BinlogSchema() {}

    /**
     * Builds the schema of a table from the TABLE_MAP event of the binlog.
     *
     * @param jdbc     the schema of the table as the JDBC knows it now; {@code null} when the
     *                 table cannot be read (no privilege, the table does not exist)
     * @param tableMap the TABLE_MAP event of the position
     * @return the schema of the table at the position of the event, or {@code null} when the
     *         schema cannot be rebuilt (the server does not send the column names, or a column of
     *         the binlog is not in the schema of the JDBC)
     */
    public static TableSchema from(TableSchema jdbc, TableMapEventData tableMap) {
        if (notRebuildable(jdbc, tableMap) != null) {
            return null;
        }
        TableMapEventMetadata metadata = tableMap.getEventMetadata();
        List<String> names = metadata.getColumnNames();

        // Every column of the binlog has to be known to the JDBC, otherwise the type of one of
        // them would be unknown and the values could not be decoded correctly.
        List<ColumnMeta> columns = new ArrayList<>(names.size());
        for (String name : names) {
            columns.add(new ColumnMeta(jdbc.column(name)));
        }

        BitSet signedness = metadata.getSignedness();
        BitSet nullability = tableMap.getColumnNullability();
        for (int i = 0; i < columns.size(); i++) {
            ColumnMeta column = columns.get(i);
            // The name and the order are the ones of the binlog, the types are the ones of the
            // source (they are the declaration of the column, the binlog does not carry them)
            column.setName(names.get(i));
            column.setOrdinal(i + 1);
            column.setPkOrdinal(0);
            if (signedness != null) {
                // A set bit means that the column is unsigned
                column.setUnsigned(signedness.get(i));
            }
            if (nullability != null) {
                // A set bit means that the column accepts nulls
                column.setNullable(nullability.get(i));
            }
        }

        List<String> primaryKeys = primaryKeys(metadata, jdbc, columns);
        for (int i = 0; i < primaryKeys.size(); i++) {
            for (ColumnMeta column : columns) {
                if (primaryKeys.get(i).equals(column.getName())) {
                    column.setPkOrdinal(i + 1);
                }
            }
        }

        return new TableSchema(jdbc.getDb(), jdbc.getTable(), columns, primaryKeys);
    }

    /**
     * Tells why the schema of a position cannot be rebuilt from the binlog.
     *
     * <p>The reason is what the operator needs: the two causes have a very different remedy. When
     * the server does not send the column names, the source has to run with
     * {@code binlog_row_metadata=FULL}; when a column of the position is not in the schema of the
     * source any more, the column was dropped after the position and its type is unknown, so no
     * remedy can rebuild that window.
     *
     * @param jdbc     the schema of the table as the JDBC knows it now; {@code null} when the
     *                 table cannot be read (no privilege, the table does not exist)
     * @param tableMap the TABLE_MAP event of the position
     * @return the reason, or {@code null} when the schema can be rebuilt
     */
    public static String notRebuildable(TableSchema jdbc, TableMapEventData tableMap) {
        if (jdbc == null) {
            return "the schema of the table cannot be read from the source";
        }
        if (tableMap == null) {
            return "the TABLE_MAP event of the position is missing";
        }
        TableMapEventMetadata metadata = tableMap.getEventMetadata();
        if (metadata == null) {
            return "the source does not send the column names of the position"
                    + " (binlog_row_metadata=FULL is needed to rebuild the schema of a position)";
        }
        List<String> names = metadata.getColumnNames();
        if (names == null || names.isEmpty()) {
            // the server sends the row metadata of the position, but not the names of the columns
            return "the source does not send the column names of the position"
                    + " (binlog_row_metadata=FULL is needed to rebuild the schema of a position)";
        }
        for (String name : names) {
            if (jdbc.column(name) == null) {
                return "the column '" + name + "' of the position is not in the schema of the source any more"
                        + " (it was dropped after the position, so its type is unknown)";
            }
        }
        return null;
    }

    /**
     * The primary key of the table at the position of the event.
     *
     * <p>The binlog knows it (the index of the columns of the key); when it does not (a key with a
     * prefix), the one of the JDBC is used, as far as its columns are still there.
     *
     * @param metadata the metadata of the TABLE_MAP event
     * @param jdbc     the schema of the table as the JDBC knows it now
     * @param columns  the columns of the table at the position of the event
     * @return the names of the primary key columns, in the order of the key
     */
    private static List<String> primaryKeys(
            TableMapEventMetadata metadata, TableSchema jdbc, List<ColumnMeta> columns) {
        List<Integer> indexes = metadata.getSimplePrimaryKeys();
        if (indexes != null && !indexes.isEmpty()) {
            List<String> keys = new ArrayList<>(indexes.size());
            for (Integer index : indexes) {
                if (index != null && index >= 0 && index < columns.size()) {
                    keys.add(columns.get(index).getName());
                }
            }
            return keys;
        }
        List<String> keys = new ArrayList<>();
        for (String name : jdbc.getPrimaryKeys()) {
            for (ColumnMeta column : columns) {
                if (name.equals(column.getName())) {
                    keys.add(name);
                    break;
                }
            }
        }
        return keys;
    }
}
