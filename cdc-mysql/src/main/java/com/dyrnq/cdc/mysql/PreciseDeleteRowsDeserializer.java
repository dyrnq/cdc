package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.io.Serializable;
import java.util.BitSet;
import java.util.Map;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.DeleteRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * Deserializer for DELETE row events ({@code DELETE_ROWS} / {@code EXT_DELETE_ROWS}).
 *
 * <p>The two corrections over the default connector implementation are described in
 * {@link CellDecoder#decodeSpecial} and {@link CellDecoder#align}.
 */
public class PreciseDeleteRowsDeserializer extends DeleteRowsEventDataDeserializer {

    private final Map<Long, TableMapEventData> tableMaps;

    public PreciseDeleteRowsDeserializer(Map<Long, TableMapEventData> tableMaps) {
        super(tableMaps);
        this.tableMaps = tableMaps;
    }

    @Override
    protected Serializable deserializeCell(ColumnType type, int metadata, int typeSize, ByteArrayInputStream in)
            throws IOException {
        Serializable value = CellDecoder.decodeSpecial(type, metadata, typeSize, in);
        if (value != CellDecoder.UNHANDLED) {
            return value;
        }
        return super.deserializeCell(type, metadata, typeSize, in);
    }

    @Override
    protected Serializable[] deserializeRow(long tableId, BitSet includedColumns, ByteArrayInputStream in)
            throws IOException {
        return CellDecoder.align(
                tableMaps, tableId, includedColumns, super.deserializeRow(tableId, includedColumns, in));
    }
}
