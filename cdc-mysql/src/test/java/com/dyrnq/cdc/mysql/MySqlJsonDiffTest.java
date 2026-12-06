package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.json.MySqlJson;
import com.dyrnq.cdc.model.json.MySqlJsonCodec;

/**
 * Unit tests of the reader and of the applier of the <b>JSON difference</b> of MySQL.
 *
 * <p>A source that runs with {@code binlog_row_value_options=PARTIAL_JSON} does not always write
 * the whole document of a JSON column: when the change is small enough, it writes the difference
 * - "the value of this path is now that" - and the capture has to rebuild the document out of the
 * document of the image before the change and the difference.
 *
 * <p>The difference of the first test was dumped straight out of the binlog of a MySQL 8.0.46 that
 * runs with {@code binlog_row_value_options=PARTIAL_JSON} (the UPDATE is
 * {@code JSON_SET(extra, '$.k1', 555555555555)}). The other two were written in the same form:
 * the operation, the length of the path, the path, and - for the operations that have a value -
 * the length of the value and the value.
 */
class MySqlJsonDiffTest {

    /**
     * The difference of {@code JSON_SET(extra, '$.k1', 555555555555)}: the operation
     * {@code REPLACE}, the path {@code $.k1} and the new value.
     */
    private static final String REPLACE = "0004242e6b310909e308b15981000000";

    /**
     * The difference of {@code JSON_REMOVE(extra, '$.s')}: the operation {@code REMOVE} and the
     * path {@code $.s}. A removal has no value.
     */
    private static final String REMOVE = "0203242e73";

    /**
     * The difference of {@code JSON_SET(extra, '$.newkey', 'v')} as an insertion: the operation
     * {@code INSERT}, the path {@code $.newkey} and the new value (the string {@code v}, which is
     * three bytes of the binary JSON: the type marker, the length and the byte).
     */
    private static final String INSERT = "0108242e6e65776b6579030c0176";

    private static byte[] hex(String text) {
        byte[] out = new byte[text.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(text.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    /**
     * The document {@code {"k1":5}} as MySQL writes it.
     */
    private static final String SIMPLE = "0001000d000b0002000505006b31";

    @Test
    @DisplayName("the JSON difference: the changes are read")
    void readsTheChanges() throws IOException {
        List<MySqlJsonDiff.Change> changes = MySqlJsonDiff.decode(hex(REPLACE));

        assertEquals(1, changes.size());
        MySqlJsonDiff.Change change = changes.get(0);
        assertEquals(MySqlJsonDiff.Operation.REPLACE, change.operation());
        assertEquals("$.k1", change.path().toString());
        assertEquals("555555555555", change.value().toJson());
    }

    @Test
    @DisplayName("the JSON difference: the removal has no value")
    void readsTheRemoval() throws IOException {
        List<MySqlJsonDiff.Change> changes = MySqlJsonDiff.decode(hex(REMOVE));

        assertEquals(1, changes.size());
        MySqlJsonDiff.Change change = changes.get(0);
        assertEquals(MySqlJsonDiff.Operation.REMOVE, change.operation());
        assertEquals("$.s", change.path().toString());
        assertEquals(null, change.value(), "a removal does not carry a value");
    }

    @Test
    @DisplayName("the JSON difference: the insertion carries the new value")
    void readsTheInsertion() throws IOException {
        List<MySqlJsonDiff.Change> changes = MySqlJsonDiff.decode(hex(INSERT));

        assertEquals(1, changes.size());
        MySqlJsonDiff.Change change = changes.get(0);
        assertEquals(MySqlJsonDiff.Operation.INSERT, change.operation());
        assertEquals("$.newkey", change.path().toString());
        assertEquals("\"v\"", change.value().toJson());
    }

    @Test
    @DisplayName("the JSON difference: the replacement is applied to the document")
    void appliesTheReplacement() throws IOException {
        MySqlJson base = MySqlJsonCodec.read(hex(SIMPLE));

        MySqlJson updated = MySqlJsonDiff.apply(base, MySqlJsonDiff.decode(hex(REPLACE)));

        assertEquals("{\"k1\":555555555555}", updated.toJson());
    }

    @Test
    @DisplayName("the JSON difference: the removal is applied to the document")
    void appliesTheRemoval() throws IOException {
        MySqlJson.Obj base = new MySqlJson.Obj();
        base.put("s", new MySqlJson.Scalar(MySqlJson.STRING, new byte[] {3, 's', 't', 'r'}));
        base.put("k1", new MySqlJson.Scalar(MySqlJson.INT16, new byte[] {5, 0}));

        MySqlJson updated = MySqlJsonDiff.apply(base, MySqlJsonDiff.decode(hex(REMOVE)));

        assertEquals("{\"k1\":5}", updated.toJson());
    }

    @Test
    @DisplayName("the JSON difference: the insertion is applied to the document")
    void appliesTheInsertion() throws IOException {
        MySqlJson base = MySqlJsonCodec.read(hex(SIMPLE));

        MySqlJson updated = MySqlJsonDiff.apply(base, MySqlJsonDiff.decode(hex(INSERT)));

        assertEquals("{\"k1\":5,\"newkey\":\"v\"}", updated.toJson());
    }

    @Test
    @DisplayName("the JSON difference: a change that does not fit the document is refused")
    void refusesAChangeThatDoesNotFit() {
        // The document does not have the member "k1": MySQL refuses such a difference too (the
        // replica would be out of sync with the source), so the capture has to refuse it as well
        MySqlJson.Obj base = new MySqlJson.Obj();
        base.put("other", new MySqlJson.Scalar(MySqlJson.INT16, new byte[] {5, 0}));

        IOException failure =
                assertThrows(IOException.class, () -> MySqlJsonDiff.apply(base, MySqlJsonDiff.decode(hex(REPLACE))));

        assertTrue(failure.getMessage().contains("$.k1"), "the reason has to name the path: " + failure.getMessage());
    }

    @Test
    @DisplayName("the JSON difference: the removal of a member that is not there is refused")
    void refusesTheRemovalOfAMemberThatIsNotThere() throws IOException {
        MySqlJson base = MySqlJsonCodec.read(hex(SIMPLE));

        assertThrows(IOException.class, () -> MySqlJsonDiff.apply(base, MySqlJsonDiff.decode(hex(REMOVE))));
    }

    @Test
    @DisplayName("the JSON difference: an unknown operation is refused")
    void refusesAnUnknownOperation() {
        // the operation 9 does not exist
        IOException failure = assertThrows(IOException.class, () -> MySqlJsonDiff.decode(hex("0904242e6b31")));

        assertTrue(
                failure.getMessage().contains("unknown operation"),
                "the reason has to say what is wrong: " + failure.getMessage());
    }

    @Test
    @DisplayName("the JSON difference: a truncated difference is refused")
    void refusesATruncatedDifference() {
        // the path of the change is not there
        assertThrows(IOException.class, () -> MySqlJsonDiff.decode(hex("0004242e")));
    }
}
