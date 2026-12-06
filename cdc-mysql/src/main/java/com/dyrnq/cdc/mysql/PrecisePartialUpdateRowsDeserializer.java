package com.dyrnq.cdc.mysql;

import java.io.IOException;
import java.io.Serializable;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import com.dyrnq.cdc.model.json.MySqlJson;
import com.dyrnq.cdc.model.json.MySqlJsonCodec;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.UpdateRowsEventDataDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * Deserializer for the "partial" UPDATE row events ({@code PARTIAL_UPDATE_ROWS_EVENT}, the type 39).
 *
 * <p>The type 39 event is what MySQL 8.0.21 and newer write for an UPDATE when the server runs
 * with {@code binlog_row_value_options=PARTIAL_JSON} (the default is the empty value, but the
 * option is on in some deployments). The connector has no deserializer for it, so the event used
 * to be decoded into nothing at all: every UPDATE of such a server was dropped, while the
 * position moved past it.
 *
 * <p>The body of the event is the body of an ordinary UPDATE event with one addition: the image
 * after the change starts with a <b>value options</b> field, followed by the <b>partial bits</b>
 * (one bit per JSON column of the table):
 * <pre>
 * table id (6) | flags (2) | var header length (2) | var header | column count (packed) |
 * columns of the image before (bitmap) | columns of the image after (bitmap) |
 * for every row:
 *     the image before the change: the null bitmap + the values
 *     the image after the change: the value options (packed) + the partial bits (only when there
 *                               is a diff) + the null bitmap + the values
 * </pre>
 *
 * <p><b>The JSON columns of the image after the change can be partial</b>: a JSON column whose
 * partial bit is set carries a <b>diff</b> ("the value of {@code $.k5} is now 555") instead of the
 * document. The diff is written exactly like a document (a length and then the bytes), so the
 * two cannot be told apart by their shape - only the partial bit says which one it is.
 *
 * <p>There is one case that can be decoded without the document of the image before the change: an
 * <b>empty</b> diff, which means that the document did not change (MySQL writes it when the two
 * images are equal). The document of the image before the change is then also the document of the
 * image after the change, and it is copied over.
 *
 * <p>A diff that is not empty is turned back into a document with the document of the image before
 * the change (see {@link MySqlJsonDiff}): the diff is decoded, applied to that document and the
 * result is written back as the binary JSON of MySQL. The document that comes out is the document
 * of the source (MySQL itself writes the documents in a buffer that it patches in place, so the
 * bytes of the source and the bytes that come out of the capture do not have to be the same -
 * the content is).
 *
 * <p>When the mode is {@link PartialJsonMode#REJECT}, such a row is refused with an error instead
 * of publishing the diff as if it were a document: the capture then blocks on that position (the
 * rows are not lost, they are read again) and says why.
 */
public class PrecisePartialUpdateRowsDeserializer extends UpdateRowsEventDataDeserializer {

    /**
     * The bit of the value options that says that the JSON columns of the image after the change
     * can be partial (a diff and not a document).
     */
    private static final int PARTIAL_JSON_UPDATES = 1;

    private final Map<Long, TableMapEventData> tableMaps;

    private final PartialJsonMode partialJson;

    public PrecisePartialUpdateRowsDeserializer(Map<Long, TableMapEventData> tableMaps) {
        this(tableMaps, PartialJsonMode.DIFF);
    }

    public PrecisePartialUpdateRowsDeserializer(Map<Long, TableMapEventData> tableMaps, PartialJsonMode partialJson) {
        super(tableMaps);
        this.tableMaps = tableMaps;
        this.partialJson = partialJson == null ? PartialJsonMode.DIFF : partialJson;
    }

    @Override
    public UpdateRowsEventData deserialize(ByteArrayInputStream in) throws IOException {
        UpdateRowsEventData eventData = new UpdateRowsEventData();
        long tableId = in.readLong(6);
        eventData.setTableId(tableId);
        in.skip(2);
        // The chunk of "extra information": the type 39 event has one, like the v2 row events
        // (the format description of the server declares the length of the post header)
        int varHeaderLength = in.readInteger(2);
        in.skip(varHeaderLength - 2);
        int columnCount = in.readPackedInteger();
        BitSet beforeColumns = in.readBitSet(columnCount, true);
        BitSet afterColumns = in.readBitSet(columnCount, true);
        eventData.setIncludedColumnsBeforeUpdate(beforeColumns);
        eventData.setIncludedColumns(afterColumns);

        List<Map.Entry<Serializable[], Serializable[]>> rows = new ArrayList<>();
        while (in.available() > 0) {
            Serializable[] beforeImage = deserializeRow(tableId, beforeColumns, in);
            BitSet partialBits = readValueOptions(tableId, in);
            Serializable[] afterImage = deserializeRow(tableId, afterColumns, in);
            if (partialBits != null) {
                applyPartialJson(tableId, beforeImage, afterImage, partialBits);
            }
            rows.add(new AbstractMap.SimpleEntry<>(beforeImage, afterImage));
        }
        eventData.setRows(rows);
        return eventData;
    }

    /**
     * Reads the value options of the image after the change and, when there is a JSON diff, the
     * partial bits (one bit per JSON column of the table).
     *
     * @param tableId the table the row belongs to
     * @param in      the input stream
     * @return the partial bits, {@code null} when no JSON column of the row is partial
     * @throws IOException when the read fails
     */
    private BitSet readValueOptions(long tableId, ByteArrayInputStream in) throws IOException {
        int valueOptions = in.readPackedInteger();
        if ((valueOptions & PARTIAL_JSON_UPDATES) == 0) {
            // No JSON column of the row is partial: the documents are written in full
            return null;
        }
        // One bit per JSON column of the table (not only the ones of the image), in the order of
        // the columns of the table
        return in.readBitSet(jsonColumnCount(tableId), true);
    }

    /**
     * Restores the documents of the JSON columns that are partial.
     *
     * @param tableId     the table the row belongs to
     * @param beforeImage the image before the change (aligned by the column index)
     * @param afterImage  the image after the change (aligned by the column index)
     * @param partialBits the partial bits: one bit per JSON column of the table
     * @throws IOException when a JSON column carries a diff that cannot be turned back into a
     *                     document
     */
    private void applyPartialJson(
            long tableId, Serializable[] beforeImage, Serializable[] afterImage, BitSet partialBits)
            throws IOException {
        TableMapEventData tableMap = tableMaps.get(tableId);
        if (tableMap == null) {
            return;
        }
        byte[] columnTypes = tableMap.getColumnTypes();
        int jsonIndex = 0;
        for (int column = 0; column < afterImage.length && column < columnTypes.length; column++) {
            if (!isJson(columnTypes[column])) {
                continue;
            }
            boolean partial = partialBits.get(jsonIndex++);
            if (!partial) {
                // The column carries the document itself
                continue;
            }
            Serializable value = afterImage[column];
            if (value == null || value == AbsentValue.INSTANCE) {
                // A JSON column that is null (or absent from the image) has no diff
                continue;
            }
            if (value instanceof byte[] && ((byte[]) value).length == 0) {
                // The diff is empty: the document did not change, so the document of the image
                // before the change is the document of the image after the change
                Serializable before = beforeImage[column];
                if (before == AbsentValue.INSTANCE) {
                    // The image before the change does not carry the column (the source does not
                    // send the whole row), so the document is not known
                    throw new IOException("the JSON column " + (column + 1) + " of the table is updated partially"
                            + " and the image before the change does not carry it, so the document is not known."
                            + " The source has to run with binlog_row_image=FULL");
                }
                afterImage[column] = before;
                continue;
            }
            if (value instanceof byte[] diffBytes) {
                afterImage[column] = restoreDocument(column, beforeImage[column], diffBytes);
            }
        }
    }

    /**
     * Turns the diff of a JSON column back into the document it describes.
     *
     * <p>The diff is applied to the document of the image before the change (the document the
     * diff is about), and the result is written back as the binary JSON of MySQL: the contract of
     * the capture does not change, the downstream still gets the base64 of the binary JSON.
     *
     * @param column  the number of the column (for the message of the error)
     * @param before  the value of the column in the image before the change
     * @param diff    the bytes of the diff
     * @return the bytes of the document after the change
     * @throws IOException when the diff cannot be turned back into a document
     */
    private byte[] restoreDocument(int column, Serializable before, byte[] diff) throws IOException {
        if (partialJson == PartialJsonMode.REJECT) {
            throw new IOException("the JSON column " + (column + 1) + " of the table is updated partially: the"
                    + " binlog carries a JSON diff instead of the document, and the capture is configured to refuse it"
                    + " (cdc.capture.mysql.partial-json=reject). Set cdc.capture.mysql.partial-json=diff to decode"
                    + " the diff, or set binlog_row_value_options='' on the source (the option takes the single value"
                    + " PARTIAL_JSON, the empty value turns it off) to write the documents in full");
        }
        if (!(before instanceof byte[] document)) {
            // The image before the change does not carry the column (the source does not send the
            // whole row), so the document the diff applies to is not known
            throw new IOException("the JSON column " + (column + 1) + " of the table is updated partially and the"
                    + " image before the change does not carry it, so the document the diff applies to is not known."
                    + " The source has to run with binlog_row_image=FULL");
        }
        try {
            MySqlJson base = MySqlJsonCodec.read(document);
            List<MySqlJsonDiff.Change> changes = MySqlJsonDiff.decode(diff);
            MySqlJson updated = MySqlJsonDiff.apply(base, changes);
            return MySqlJsonCodec.write(updated);
        } catch (IOException e) {
            // The diff is refused: the capture blocks on the row instead of publishing a document
            // that is not the document of the source
            throw new IOException(
                    "the JSON column " + (column + 1) + " of the table is updated partially and its"
                            + " JSON diff cannot be decoded: " + e.getMessage(),
                    e);
        }
    }

    /**
     * @param tableId the table the row belongs to
     * @return the number of JSON columns of the table
     */
    private int jsonColumnCount(long tableId) {
        TableMapEventData tableMap = tableMaps.get(tableId);
        if (tableMap == null) {
            return 0;
        }
        int count = 0;
        for (byte type : tableMap.getColumnTypes()) {
            if (isJson(type)) {
                count++;
            }
        }
        return count;
    }

    /**
     * @param type the binlog type of a column
     * @return whether the column is a JSON column
     */
    private static boolean isJson(byte type) {
        // The type of a column is a byte, the code of the enum is an int: the JSON code
        // (0xf5) does not fit in a positive byte, so the byte has to be masked
        return (type & 0xFF) == ColumnType.JSON.getCode();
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
