package com.dyrnq.cdc.mysql;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;

/**
 * Mapping from a row array to column names / column values.
 *
 * <p>The row array has already been aligned to the "table column index" by
 * {@link PreciseWriteRowsDeserializer} and friends (the absent columns are padded with
 * {@link AbsentValue#INSTANCE}); here we only bind by column name and convert the values.
 */
public class RowDecoder {

    /**
     * Decodes one row.
     *
     * @param schema  table schema
     * @param tableMap the TABLE_MAP definition of that table (provides the binlog metadata of each column)
     * @param row     the row array aligned by column index
     * @return column name to JSON value, the key order equals the table column order
     */
    public Map<String, Object> decode(TableSchema schema, TableMapEventData tableMap, Serializable[] row) {
        Map<String, Object> values = new LinkedHashMap<>();
        List<ColumnMeta> columns = schema.getColumns();
        int[] metas = tableMap == null ? null : tableMap.getColumnMetadata();
        for (int i = 0; i < columns.size(); i++) {
            ColumnMeta column = columns.get(i);
            Object raw = row != null && i < row.length ? row[i] : null;
            int meta = metas != null && i < metas.length ? metas[i] : 0;
            values.put(column.getName(), ValueConverter.convert(column, raw, meta));
        }
        return values;
    }

    /**
     * The columns that are <b>not</b> in the image of the row.
     *
     * <p>A column that is not in the image of a row is not a column whose value is NULL: its value
     * is simply not known. The source does not send it when it does not send the whole row
     * ({@code binlog_row_image=MINIMAL}), and the value of such a column cannot be published: the
     * sink would write it as NULL and overwrite the value of the destination.
     *
     * @param schema the table schema
     * @param row    the row array aligned by column index
     * @return the names of the columns that are not in the image, in the order of the table
     */
    public List<String> absentColumns(TableSchema schema, Serializable[] row) {
        List<String> absent = new ArrayList<>();
        List<ColumnMeta> columns = schema.getColumns();
        int length = row == null ? 0 : row.length;
        for (int i = 0; i < columns.size(); i++) {
            if (i >= length || row[i] == AbsentValue.INSTANCE) {
                absent.add(columns.get(i).getName());
            }
        }
        return absent;
    }

    /**
     * Decodes one row, but only the columns that are in its image.
     *
     * <p>A column that is not in the image of the row is <b>not</b> a column whose value is
     * NULL: its value is simply not known. The two are different, and the difference matters
     * for the image before an update: the sink has to know which row the update replaces, so a
     * column whose value is unknown cannot be used to address it.
     *
     * @param schema  table schema
     * @param tableMap the TABLE_MAP definition of that table
     * @param row     the row array aligned by column index
     * @return column name to JSON value, the columns that are not in the image are not there
     */
    public Map<String, Object> decodePresent(TableSchema schema, TableMapEventData tableMap, Serializable[] row) {
        Map<String, Object> values = new LinkedHashMap<>();
        List<ColumnMeta> columns = schema.getColumns();
        int[] metas = tableMap == null ? null : tableMap.getColumnMetadata();
        int length = row == null ? 0 : row.length;
        for (int i = 0; i < columns.size(); i++) {
            ColumnMeta column = columns.get(i);
            if (i >= length || row[i] == AbsentValue.INSTANCE) {
                // the column is not in the image of the row: its value is not known
                continue;
            }
            int meta = metas != null && i < metas.length ? metas[i] : 0;
            values.put(column.getName(), ValueConverter.convert(column, row[i], meta));
        }
        return values;
    }
}
