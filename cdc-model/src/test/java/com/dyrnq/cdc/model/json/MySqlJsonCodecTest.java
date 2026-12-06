package com.dyrnq.cdc.model.json;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of the reader and of the writer of the <b>MySQL binary JSON</b> format.
 *
 * <p>That is the format MySQL stores a JSON column in: a type marker and then the value in a
 * compact form. The capture hands the bytes of that form to the downstream, and the reader and
 * the writer of the capture have to be exact - a document that is read and written again has to
 * be byte for byte the document that was read.
 *
 * <p>The bytes of the three documents below were dumped straight out of the binlog of a MySQL
 * 8.0.46 that runs with {@code binlog_row_value_options=PARTIAL_JSON}:
 * <ul>
 *     <li>{@code {"k1":5}} - the document of the image before the first change;</li>
 *     <li>{@code {"k1":555555555555}} - the document of the image after it;</li>
 *     <li>{@code {"s":"str","k1":5,"arr":[1,2,3],"obj":{"a":true,"b":null}}} - a document with a
 *         string, a number, an array and an object.</li>
 * </ul>
 */
class MySqlJsonCodecTest {

    /**
     * The document {@code {"k1":5}} as MySQL writes it.
     */
    private static final String SIMPLE = "0001000d000b0002000505006b31";

    /**
     * The document {@code {"k1":555555555555}} as MySQL writes it.
     */
    private static final String LONG_NUMBER = "00010015000b000200090d006b31e308b15981000000";

    /**
     * The document {@code {"s":"str","k1":5,"arr":[1,2,3],"obj":{"a":true,"b":null}}} as MySQL
     * writes it.
     */
    private static final String NESTED =
            "0004004e00200001002100020023000300260003000c2900050500022d00003a00736b316172726"
                    + "f626a0373747203000d000501000502000503000200140012000100130001000401000400006162";

    private static byte[] hex(String text) {
        byte[] out = new byte[text.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(text.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    /**
     * A string of the binary format: the length and the bytes.
     *
     * <p>The length is written with the variable length encoding of MySQL: a byte below 251 is
     * the length itself, {@code 0xFC} is followed by two bytes, {@code 0xFD} by three and
     * {@code 0xFE} by eight.
     *
     * @param value the text
     * @return the content of the value
     */
    private static byte[] string(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] length;
        if (bytes.length < 251) {
            length = new byte[] {(byte) bytes.length};
        } else if (bytes.length < 65536) {
            length = new byte[] {(byte) 0xFC, (byte) (bytes.length & 0xFF), (byte) (bytes.length >>> 8 & 0xFF)};
        } else {
            length = new byte[] {
                (byte) 0xFD,
                (byte) (bytes.length & 0xFF),
                (byte) (bytes.length >>> 8 & 0xFF),
                (byte) (bytes.length >>> 16 & 0xFF)
            };
        }
        byte[] out = new byte[length.length + bytes.length];
        System.arraycopy(length, 0, out, 0, length.length);
        System.arraycopy(bytes, 0, out, length.length, bytes.length);
        return out;
    }

    /**
     * A number of 16 bits.
     *
     * @param value the value
     * @return the content of the value
     */
    private static byte[] int16(int value) {
        return new byte[] {(byte) (value & 0xFF), (byte) (value >>> 8 & 0xFF)};
    }

    @Test
    @DisplayName("the binary JSON of MySQL: the document is read")
    void readsTheDocument() throws IOException {
        assertEquals("{\"k1\":5}", MySqlJsonCodec.read(hex(SIMPLE)).toJson());
        assertEquals(
                "{\"k1\":555555555555}", MySqlJsonCodec.read(hex(LONG_NUMBER)).toJson());
        assertEquals(
                "{\"s\":\"str\",\"k1\":5,\"arr\":[1,2,3],\"obj\":{\"a\":true,\"b\":null}}",
                MySqlJsonCodec.read(hex(NESTED)).toJson());
    }

    @Test
    @DisplayName("the binary JSON of MySQL: the document is written byte for byte as it was read")
    void writesTheDocumentAsItWasRead() throws IOException {
        assertArrayEquals(hex(SIMPLE), MySqlJsonCodec.write(MySqlJsonCodec.read(hex(SIMPLE))));
        assertArrayEquals(hex(LONG_NUMBER), MySqlJsonCodec.write(MySqlJsonCodec.read(hex(LONG_NUMBER))));
        assertArrayEquals(hex(NESTED), MySqlJsonCodec.write(MySqlJsonCodec.read(hex(NESTED))));
    }

    @Test
    @DisplayName("the binary JSON of MySQL: the members are sorted the way MySQL sorts them")
    void sortsTheMembers() throws IOException {
        // The members are put in an order that is not the order of MySQL
        MySqlJson.Obj object = new MySqlJson.Obj();
        object.put("obj", nested());
        object.put("arr", array());
        object.put("k1", new MySqlJson.Scalar(MySqlJson.INT16, int16(5)));
        object.put("s", new MySqlJson.Scalar(MySqlJson.STRING, string("str")));

        // MySQL sorts the names by the length of the name first and by the bytes second:
        // "s" before "k1" before "arr" before "obj"
        assertArrayEquals(hex(NESTED), MySqlJsonCodec.write(object));
    }

    @Test
    @DisplayName("the binary JSON of MySQL: a document that does not fit is written in the large form")
    void writesTheLargeForm() throws IOException {
        // The content of the object does not fit in the entries of 16 bits: MySQL writes it as a
        // large object
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < 70000; i++) {
            text.append('x');
        }
        MySqlJson.Obj object = new MySqlJson.Obj();
        object.put("k", new MySqlJson.Scalar(MySqlJson.STRING, string(text.toString())));

        byte[] bytes = MySqlJsonCodec.write(object);

        assertEquals(MySqlJson.LARGE_OBJECT, bytes[0] & 0xFF, "the document is a large object");
        assertEquals(
                "{\"k\":\"" + text + "\"}",
                MySqlJsonCodec.read(bytes).toJson(),
                "the document that is written and read again is the document");
    }

    @Test
    @DisplayName("the binary JSON of MySQL: bytes that are not a document are refused")
    void refusesTheBytesThatAreNotADocument() {
        // the type marker 0x7f does not exist
        IOException failure = assertThrows(IOException.class, () -> MySqlJsonCodec.read(hex("7f01")));

        assertTrue(
                failure.getMessage().contains("type marker"),
                "the reason has to say what is wrong: " + failure.getMessage());
    }

    @Test
    @DisplayName("the binary JSON of MySQL: a truncated document is refused")
    void refusesATruncatedDocument() {
        // the object announces four members but only carries one
        assertThrows(IOException.class, () -> MySqlJsonCodec.read(hex("0004000d0020000100")));
    }

    /**
     * The object {@code {"a":true,"b":null}}.
     *
     * @return the object
     */
    private static MySqlJson.Obj nested() {
        MySqlJson.Obj object = new MySqlJson.Obj();
        object.put("a", new MySqlJson.Scalar(MySqlJson.LITERAL, new byte[] {MySqlJson.LITERAL_TRUE}));
        object.put("b", new MySqlJson.Scalar(MySqlJson.LITERAL, new byte[] {MySqlJson.LITERAL_NULL}));
        return object;
    }

    /**
     * The array {@code [1,2,3]}.
     *
     * @return the array
     */
    private static MySqlJson.Arr array() {
        MySqlJson.Arr array = new MySqlJson.Arr();
        array.add(new MySqlJson.Scalar(MySqlJson.INT16, int16(1)));
        array.add(new MySqlJson.Scalar(MySqlJson.INT16, int16(2)));
        array.add(new MySqlJson.Scalar(MySqlJson.INT16, int16(3)));
        return array;
    }
}
