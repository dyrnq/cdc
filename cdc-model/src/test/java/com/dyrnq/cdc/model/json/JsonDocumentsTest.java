package com.dyrnq.cdc.model.json;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the JSON text of a document that a capture publishes.
 *
 * <p>The capture publishes a JSON column as the base64 of the binary JSON of MySQL, and a landing
 * that needs a document (a {@code JSONB} of PostgreSQL, an object of Elasticsearch) reads the
 * bytes of the document. The text of the document is the one that {@code CAST(column AS CHAR)}
 * gives in MySQL.
 */
class JsonDocumentsTest {

    /**
     * The document {@code {"k1":5}} as MySQL writes it.
     */
    private static final String SIMPLE = "0001000d000b0002000505006b31";

    /**
     * The empty document {@code {}} as MySQL writes it.
     */
    private static final String EMPTY = "0000000400";

    private static byte[] hex(String text) {
        byte[] out = new byte[text.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(text.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    @Test
    @DisplayName("the binary JSON of MySQL is read as the JSON text of the document")
    void readsTheBinaryJson() {
        assertEquals("{\"k1\":5}", JsonDocuments.text(hex(SIMPLE)));
        assertEquals("{}", JsonDocuments.text(hex(EMPTY)));
    }

    @Test
    @DisplayName("the bytes that are not a document are the JSON text itself")
    void readsTheTextOfAProducer() {
        String text = "{\"k1\":5}";
        assertEquals(text, JsonDocuments.text(text.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("the bytes of a malformed document do not break the landing")
    void survivesAMalformedDocument() {
        // the type marker 0x7f does not exist: the bytes are not a document of the binary format
        byte[] bytes = hex("7f01");
        assertEquals(new String(bytes, StandardCharsets.UTF_8), JsonDocuments.text(bytes));
    }
}
