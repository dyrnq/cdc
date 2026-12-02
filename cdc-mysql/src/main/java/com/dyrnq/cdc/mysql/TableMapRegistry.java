package com.dyrnq.cdc.mysql;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;

/**
 * Registry of TABLE_MAP events.
 *
 * <p>A TABLE_MAP event describes "which columns of which table take part in the current row
 * image, and with which binlog types"; it is a precondition for decoding row events.
 * The Map instance kept here is handed to {@code EventDeserializer} as well: it is the very
 * same instance the connector writes into while parsing TABLE_MAP events and the very same
 * one the row deserializers read from.
 *
 * <p>Note: the local MySQL runs with {@code binlog_row_metadata=MINIMAL}, so the TABLE_MAP
 * carries <b>no column names</b>; the column names have to be filled in from the JDBC metadata
 * by {@link TableSchemaCache}.
 */
public class TableMapRegistry {

    private final Map<Long, TableMapEventData> tableMaps = new ConcurrentHashMap<>();

    /**
     * Exposes the underlying Map for the use of {@code EventDeserializer}.
     *
     * @return the TABLE_MAP table (tableId to table definition)
     */
    public Map<Long, TableMapEventData> raw() {
        return tableMaps;
    }

    /**
     * Looks up a table definition by tableId.
     *
     * @param tableId table ID
     * @return the table definition, {@code null} when it is not registered
     */
    public TableMapEventData find(long tableId) {
        return tableMaps.get(tableId);
    }

    /**
     * @return the number of registered tables
     */
    public int size() {
        return tableMaps.size();
    }

    /**
     * Clears the registry.
     */
    public void clear() {
        tableMaps.clear();
    }
}
