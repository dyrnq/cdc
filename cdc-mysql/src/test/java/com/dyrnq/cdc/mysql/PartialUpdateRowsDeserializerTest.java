package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

/**
 * Unit tests of the deserializer of the "partial" UPDATE event ({@code PARTIAL_UPDATE_ROWS_EVENT},
 * the type 39).
 *
 * <p>MySQL 8.0.21 and newer write that event instead of the ordinary UPDATE event when the server
 * runs with {@code binlog_row_value_options=PARTIAL_JSON}. The connector has no deserializer for
 * it, so every UPDATE of such a server was decoded into nothing at all: the rows were dropped and
 * the position moved past them.
 *
 * <p>The bytes of the two samples below were dumped straight out of the binlog of a MySQL 8.4.13
 * that runs with {@code binlog_row_value_options=PARTIAL_JSON}. The table is
 * {@code cdc39f.t_p (id BIGINT UNSIGNED, name VARCHAR(256), qty INT, extra JSON)} and its
 * TABLE_MAP says exactly that:
 * <pre>
 * the type of the columns : 8 (LONGLONG), 15 (VARCHAR), 3 (LONG), 245 (JSON)
 * the metadata of the columns: 0, 256, 0, 4
 * </pre>
 *
 * <p>The body of the event is the body of an ordinary UPDATE event with one addition: the image
 * after the change starts with the <b>value options</b> and the <b>partial bits</b> (one bit per
 * JSON column of the table):
 * <pre>
 * table id (6) | flags (2) | var header length (2) | column count (1) |
 * the columns of the image before (1) | the columns of the image after (1) |
 * the image before the change: the null bitmap (1) + the values |
 * the value options (1) + the partial bits (1) |
 * the image after the change: the null bitmap (1) + the values
 * </pre>
 *
 * <p><b>The JSON columns of the image after the change can be partial</b>: a column whose partial
 * bit is set carries a <b>difference</b> ("the value of {@code $.k1} is now 555555555555")
 * instead of the document. The difference is turned back into a document with the document of the
 * image before the change (see {@link MySqlJsonDiff}), unless the capture is configured to refuse
 * such a difference.
 */
class PartialUpdateRowsDeserializerTest {

    /**
     * The table of the samples: {@code cdc39f.t_p}.
     */
    private static final long TABLE_ID = 119L;

    /**
     * The body of the UPDATE that changes the quantity from 7 to 9 and leaves the JSON alone.
     *
     * <p>The value options are {@code 1} (the JSON columns can be partial) and the partial bits
     * are {@code 1} (the JSON column is partial). The value of the JSON column in the image after
     * the change is the length {@code 0}: an <b>empty diff</b>, which means that the document did
     * not change.
     */
    private static final String EMPTY_DIFF_EVENT =
            "7700000000000100020004ffff00010000000000000002006161070000000e0000000001000d000b0002000505006b31"
                    + "0101000100000000000000020061610900000000000000";

    /**
     * The body of the UPDATE that changes the JSON with {@code JSON_SET(extra, '$.k1', 555555555555)}.
     *
     * <p>The value of the JSON column in the image after the change is a <b>diff</b> (the length
     * {@code 16} and then the diff itself), not a document. The diff is turned back into a
     * document with the document of the image before the change.
     */
    private static final String JSON_DIFF_EVENT =
            "7700000000000100020004ffff00010000000000000002006262090000000e0000000001000d000b000200052b026b31"
                    + "01010001000000000000000200626209000000100000000004242e6b310909e308b15981000000";

    /**
     * The document of the JSON column: the "binary JSON" of MySQL, which is what the binlog
     * carries.
     */
    private static final byte[] JSON_DOCUMENT = hex("0001000d000b0002000505006b31");

    /**
     * The document of the JSON column of the image before the change of {@link #JSON_DIFF_EVENT}:
     * the value of {@code $.k1} is already 555555555555 there.
     */
    private static final byte[] JSON_DOCUMENT_LARGE = hex("0001000d000b000200052b026b31");

    /**
     * The document that the diff of {@link #JSON_DIFF_EVENT} describes: the value of
     * {@code $.k1} is 555555555555 and nothing else changes.
     */
    private static final byte[] JSON_DOCUMENT_AFTER = hex("00010015000b000200090d006b31e308b15981000000");

    /**
     * @return the TABLE_MAP of the table of the samples
     */
    private static Map<Long, TableMapEventData> tableMaps() {
        TableMapEventData tableMap = new TableMapEventData();
        tableMap.setDatabase("cdc39f");
        tableMap.setTable("t_p");
        tableMap.setTableId(TABLE_ID);
        tableMap.setColumnTypes(new byte[] {8, 15, 3, (byte) 0xf5});
        tableMap.setColumnMetadata(new int[] {0, 256, 0, 4});
        Map<Long, TableMapEventData> tableMaps = new HashMap<>();
        tableMaps.put(TABLE_ID, tableMap);
        return tableMaps;
    }

    /**
     * Decodes the body of a type 39 event.
     *
     * @param hexBody the body of the event
     * @return the event data
     * @throws IOException when the body cannot be decoded
     */
    private static UpdateRowsEventData deserialize(String hexBody) throws IOException {
        return deserialize(hexBody, PartialJsonMode.DIFF);
    }

    /**
     * Decodes the body of a type 39 event.
     *
     * @param hexBody the body of the event
     * @param mode    what the deserializer does with a JSON column that carries a difference
     * @return the event data
     * @throws IOException when the body cannot be decoded
     */
    private static UpdateRowsEventData deserialize(String hexBody, PartialJsonMode mode) throws IOException {
        PrecisePartialUpdateRowsDeserializer deserializer = new PrecisePartialUpdateRowsDeserializer(tableMaps(), mode);
        return deserializer.deserialize(new ByteArrayInputStream(hex(hexBody)));
    }

    private static byte[] hex(String s) {
        int n = s.length() / 2;
        byte[] out = new byte[n];
        for (int i = 0; i < n; i++) {
            out[i] = (byte) Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    @Test
    @DisplayName("the type 39 event: the image before the change and the image after it are decoded")
    void decodesBothImages() throws IOException {
        UpdateRowsEventData data = deserialize(EMPTY_DIFF_EVENT);

        assertEquals(1, data.getRows().size());
        Map.Entry<Serializable[], Serializable[]> row = data.getRows().get(0);

        // the image before the change
        assertEquals(1L, ((Number) row.getKey()[0]).longValue());
        assertArrayEquals("aa".getBytes(StandardCharsets.UTF_8), (byte[]) row.getKey()[1]);
        assertEquals(7, ((Number) row.getKey()[2]).intValue());
        assertArrayEquals(JSON_DOCUMENT, (byte[]) row.getKey()[3]);

        // the image after the change: the quantity is 9 now
        assertEquals(1L, ((Number) row.getValue()[0]).longValue());
        assertArrayEquals("aa".getBytes(StandardCharsets.UTF_8), (byte[]) row.getValue()[1]);
        assertEquals(9, ((Number) row.getValue()[2]).intValue());
    }

    @Test
    @DisplayName("the type 39 event: a JSON column with an empty diff keeps the document")
    void keepsTheDocumentOnAnEmptyDiff() throws IOException {
        // the diff of the JSON column is empty, which means that the document did not change:
        // the document of the image before the change is the document of the image after it
        UpdateRowsEventData data = deserialize(EMPTY_DIFF_EVENT);

        Map.Entry<Serializable[], Serializable[]> row = data.getRows().get(0);
        assertArrayEquals(JSON_DOCUMENT, (byte[]) row.getValue()[3]);
    }

    @Test
    @DisplayName("the type 39 event: a JSON column with a real diff is turned back into a document")
    void decodesARealDiff() throws IOException {
        // the JSON column of the image after the change carries a diff instead of the document:
        // the diff is applied to the document of the image before the change, so the row can be
        // published
        UpdateRowsEventData data = deserialize(JSON_DIFF_EVENT);

        Map.Entry<Serializable[], Serializable[]> row = data.getRows().get(0);
        assertArrayEquals(JSON_DOCUMENT_LARGE, (byte[]) row.getKey()[3], "the document before the change");
        assertArrayEquals(JSON_DOCUMENT_AFTER, (byte[]) row.getValue()[3], "the document after the change");
    }

    @Test
    @DisplayName("the type 39 event: a JSON column with a real diff is refused in the reject mode")
    void refusesARealDiff() {
        // the capture is configured to refuse a JSON difference: the row must not be decoded (the
        // capture blocks on it instead of publishing the diff as if it were a document)
        IOException failure =
                assertThrows(IOException.class, () -> deserialize(JSON_DIFF_EVENT, PartialJsonMode.REJECT));

        assertTrue(
                failure.getMessage().contains("JSON diff"),
                "the reason has to say what is wrong: " + failure.getMessage());
        assertTrue(
                failure.getMessage().contains("binlog_row_value_options"),
                "the reason has to tell the operator what to change: " + failure.getMessage());
    }

    @Test
    @DisplayName("the type 39 event is registered in the deserializer registry")
    void isRegistered() {
        EventDeserializer deserializer = EventDeserializerFactory.create(new HashMap<>());

        assertTrue(
                deserializer.getEventDataDeserializer(EventType.PARTIAL_UPDATE_ROWS_EVENT)
                        instanceof PrecisePartialUpdateRowsDeserializer,
                "the type 39 event must have a deserializer of its own, otherwise it is decoded into"
                        + " nothing and the rows of it are dropped");
    }
}
