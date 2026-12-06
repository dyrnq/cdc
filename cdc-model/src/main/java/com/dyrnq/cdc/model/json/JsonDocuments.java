package com.dyrnq.cdc.model.json;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * The JSON text of a document that a capture publishes.
 *
 * <p>A capture publishes a JSON column as the base64 of the <b>binary JSON</b> of MySQL (the
 * contract of the capture, see {@link MySqlJson}): a landing that needs a document (a
 * {@code JSONB} of PostgreSQL, an object of Elasticsearch) reads the bytes of the document with
 * {@link #text(byte[])}.
 */
public final class JsonDocuments {

    private JsonDocuments() {}

    /**
     * The JSON text of the bytes of a document.
     *
     * <p>The bytes that a capture publishes are the bytes of the binary JSON of MySQL, and the
     * text is the one that {@code CAST(column AS CHAR)} gives in MySQL. The bytes that are not a
     * document of that format are the JSON text itself: a producer that publishes the text of a
     * document is read as it is.
     *
     * @param bytes the bytes of the document
     * @return the JSON text
     */
    public static String text(byte[] bytes) {
        try {
            return MySqlJsonCodec.read(bytes).toJson();
        } catch (IOException | RuntimeException e) {
            // the bytes are not a document of the binary format (a malformed document raises an
            // exception of the reader): they are the JSON text of the producer
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }
}
