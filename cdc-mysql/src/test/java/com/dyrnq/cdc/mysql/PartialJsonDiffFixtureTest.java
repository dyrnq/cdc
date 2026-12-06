package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.model.json.MySqlJsonCodec;
import com.github.shyiko.mysql.binlog.event.Event;

/**
 * Replays a real binlog of a source that writes the JSON columns as a <b>difference</b>.
 *
 * <p>The fixture {@code binlog/mysql-bin.partial-diff.000001} was dumped straight out of a MySQL
 * 8.0.46 that runs with {@code binlog_row_value_options=PARTIAL_JSON}. The table is
 * {@code jsondiff.t_j (id BIGINT UNSIGNED, extra JSON)} and its content is in this order:
 * <pre>
 * INSERT  '{"s":"str","k1":5,"arr":[1,2,3],"obj":{"a":true,"b":null}}'
 * UPDATE  JSON_SET(extra, '$.k1', 555555555555)   → the after image carries a difference
 * UPDATE  JSON_REMOVE(extra, '$.s')               → the after image carries a difference
 * UPDATE  JSON_ARRAY_APPEND(extra, '$.arr', 9)    → the after image carries the document
 * UPDATE  JSON_SET(extra, '$.newkey', 'v')        → the after image carries the document
 * </pre>
 *
 * <p>MySQL writes the difference when it is smaller than the document, so the two first UPDATEs
 * carry one and the two last ones carry the document. The capture has to turn the difference
 * back into a document, otherwise the row of the two first UPDATEs cannot be published at all.
 *
 * <p>The fixture holds the statements that created the database and the table as well, so the
 * router publishes them as DDL records; the test only looks at the records of the rows.
 *
 * <p><b>The check that matters</b>: the document that the capture rebuilds is compared with the
 * document that MySQL itself wrote in the image before the <i>next</i> change. MySQL patches its
 * own buffer in place, so the bytes of the two are not always the same - but the content has to
 * be, and it is the content of the source that the downstream gets.
 */
class PartialJsonDiffFixtureTest {

    /**
     * The table of the fixture: {@code jsondiff.t_j}.
     */
    private static final String DB = "jsondiff";

    private static final String TABLE = "t_j";

    private static final String FILE = "binlog/mysql-bin.partial-diff.000001";

    /**
     * The document of the INSERT: the base of the two differences.
     */
    private static final String BASE = "{\"s\":\"str\",\"k1\":5,\"arr\":[1,2,3],\"obj\":{\"a\":true,\"b\":null}}";

    /**
     * The document after {@code JSON_SET(extra, '$.k1', 555555555555)}.
     */
    private static final String AFTER_SET =
            "{\"s\":\"str\",\"k1\":555555555555,\"arr\":[1,2,3],\"obj\":{\"a\":true,\"b\":null}}";

    /**
     * The document after {@code JSON_REMOVE(extra, '$.s')}.
     */
    private static final String AFTER_REMOVE = "{\"k1\":555555555555,\"arr\":[1,2,3],\"obj\":{\"a\":true,\"b\":null}}";

    /**
     * The document after {@code JSON_ARRAY_APPEND(extra, '$.arr', 9)}.
     */
    private static final String AFTER_APPEND =
            "{\"k1\":555555555555,\"arr\":[1,2,3,9],\"obj\":{\"a\":true,\"b\":null}}";

    /**
     * The document after {@code JSON_SET(extra, '$.newkey', 'v')}.
     */
    private static final String AFTER_NEW_KEY =
            "{\"k1\":555555555555,\"arr\":[1,2,3,9],\"obj\":{\"a\":true,\"b\":null},\"newkey\":\"v\"}";

    /**
     * A schema cache that knows the schema of the table.
     */
    private static class FixedCache extends TableSchemaCache {

        private final TableSchema schema;

        FixedCache(TableSchema schema) {
            super("jdbc:mysql://127.0.0.1:1/" + DB, "cdc", "cdc");
            this.schema = schema;
        }

        @Override
        public TableSchema get(String db, String table) {
            return schema;
        }

        @Override
        public void invalidate(String db, String table) {
            // the schema of the source does not change in the test
        }
    }

    /**
     * The schema of the table of the fixture.
     *
     * @return the schema
     */
    private static TableSchema schema() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("id", 1, "BIGINT UNSIGNED", true, false, 1));
        columns.add(column("extra", 2, "JSON", false, true, 0));
        // a JSON document is a binary value: the contract renders it as base64
        columns.get(1).setBinary(true);
        return new TableSchema(DB, TABLE, columns, List.of("id"));
    }

    private static ColumnMeta column(
            String name, int ordinal, String typeName, boolean unsigned, boolean nullable, int pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setOrdinal(ordinal);
        column.setTypeName(typeName);
        column.setUnsigned(unsigned);
        column.setNullable(nullable);
        column.setPkOrdinal(pk);
        return column;
    }

    /**
     * Reads the events of the fixture file.
     *
     * @param tableMaps the registry that the TABLE_MAP events are read into
     * @return the list of events
     * @throws IOException when the file cannot be read
     */
    private static List<Event> events(TableMapRegistry tableMaps) throws IOException {
        byte[] bytes;
        try (InputStream in = PartialJsonDiffFixtureTest.class.getClassLoader().getResourceAsStream(FILE)) {
            if (in == null) {
                throw new IOException("fixture not found: " + FILE);
            }
            bytes = in.readAllBytes();
        }
        var deserializer = EventDeserializerFactory.create(tableMaps.raw());
        // the first 4 bytes are the header of the binlog file
        var stream =
                new com.github.shyiko.mysql.binlog.io.ByteArrayInputStream(Arrays.copyOfRange(bytes, 4, bytes.length));
        List<Event> out = new ArrayList<>();
        while (true) {
            Event event = deserializer.nextEvent(stream);
            if (event == null) {
                break;
            }
            out.add(event);
        }
        return out;
    }

    /**
     * Replays the fixture and collects the records of the rows produced by the router.
     *
     * <p>The fixture also holds the statements that created the database and the table, so the
     * router publishes them as DDL records; they are of no interest here.
     *
     * @return the change records
     * @throws Exception when the replay fails
     */
    private static List<CdcRecord> replay() throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setBinlogFilename("mysql-bin.partial-diff.000001");

        List<CdcRecord> records = new ArrayList<>();
        try (TableSchemaCache cache = new FixedCache(schema())) {
            BinlogEventRouter router = new BinlogEventRouter(config, tableMaps, cache);
            for (Event event : events(tableMaps)) {
                for (CdcRecord record : router.route(event)) {
                    if (record.getOp() != OpType.DDL) {
                        records.add(record);
                    }
                }
            }
            assertEquals(0, router.schemaMismatch(), "the schema guard should not drop any event");
        }
        return records;
    }

    /**
     * The JSON text of the document of a column of an image of a record.
     *
     * @param record the record
     * @param before  whether the image before the change is wanted
     * @return the JSON text of the document
     * @throws IOException when the document cannot be read
     */
    private static String document(CdcRecord record, boolean before) throws IOException {
        Object value =
                before ? record.getBefore().get("extra") : record.getRow().get("extra");
        byte[] bytes = Base64.getDecoder().decode(String.valueOf(value));
        return MySqlJsonCodec.read(bytes).toJson();
    }

    @Test
    @DisplayName("real binlog replay: the UPDATEs whose JSON column carries a difference are published")
    void publishesTheUpdatesWithADifference() throws Exception {
        List<CdcRecord> records = replay();

        assertEquals(5, records.size(), "the INSERT and the four UPDATEs have to be published: " + records.size());
        assertEquals(OpType.INSERT, records.get(0).getOp());
        for (int i = 1; i < records.size(); i++) {
            assertEquals(OpType.UPDATE_AFTER, records.get(i).getOp(), "the record " + i + " is an UPDATE");
        }
    }

    @Test
    @DisplayName("real binlog replay: the document of the INSERT is the document of the source")
    void carriesTheDocumentOfTheInsert() throws Exception {
        List<CdcRecord> records = replay();

        assertEquals(BASE, document(records.get(0), false));
    }

    @Test
    @DisplayName("real binlog replay: the difference of the first UPDATE is turned back into a document")
    void restoresTheDocumentOfTheFirstUpdate() throws Exception {
        List<CdcRecord> records = replay();

        // the after image of the first UPDATE carries a difference, not a document
        assertEquals(AFTER_SET, document(records.get(1), false));
    }

    @Test
    @DisplayName("real binlog replay: the document that the capture rebuilds is the document of MySQL")
    void rebuildsTheDocumentOfTheSource() throws Exception {
        List<CdcRecord> records = replay();

        // the document that the capture rebuilds out of the difference is the document that MySQL
        // itself wrote in the image before the next change
        assertEquals(document(records.get(2), true), document(records.get(1), false));
        assertEquals(document(records.get(3), true), document(records.get(2), false));
    }

    @Test
    @DisplayName("real binlog replay: the difference of the second UPDATE is turned back into a document")
    void restoresTheDocumentOfTheSecondUpdate() throws Exception {
        List<CdcRecord> records = replay();

        assertEquals(AFTER_REMOVE, document(records.get(2), false));
    }

    @Test
    @DisplayName("real binlog replay: the UPDATEs whose JSON column carries the document keep it")
    void keepsTheDocumentsOfTheSource() throws Exception {
        List<CdcRecord> records = replay();

        assertEquals(AFTER_APPEND, document(records.get(3), false));
        assertEquals(AFTER_NEW_KEY, document(records.get(4), false));
    }

    @Test
    @DisplayName("real binlog replay: the JSON column is the binary JSON of MySQL")
    void carriesTheBinaryJsonOfMysql() throws Exception {
        List<CdcRecord> records = replay();

        byte[] bytes = Base64.getDecoder()
                .decode(String.valueOf(records.get(1).getRow().get("extra")));
        assertEquals(0x00, bytes[0] & 0xFF, "the type marker of the MySQL binary JSON");
        assertTrue(
                new String(bytes, StandardCharsets.ISO_8859_1).contains("k1"),
                "the document is the binary JSON of MySQL");
    }
}
