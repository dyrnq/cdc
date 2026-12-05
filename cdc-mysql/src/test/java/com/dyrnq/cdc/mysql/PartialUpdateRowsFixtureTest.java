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
import com.github.shyiko.mysql.binlog.event.Event;

/**
 * Replays {@link BinlogEventRouter} with <b>a real binlog file of a server that writes the
 * "partial" UPDATE events</b>.
 *
 * <p>The fixture {@code binlog/mysql-bin.partial.000001} was dumped straight out of a MySQL
 * 8.4.13 that runs with {@code binlog_row_value_options=PARTIAL_JSON}, its content is in this
 * order:
 * <pre>
 * INSERT                            → op=0
 * UPDATE (the quantity changes)     → op=2 (the type 39 event)
 * UPDATE (the name changes)         → op=2 (the type 39 event)
 * </pre>
 *
 * <p>The point of this test is the type 39 event: the connector has no deserializer for it, so
 * the event was decoded into nothing at all and the two UPDATEs were dropped while the position
 * moved past them. The capture of a server that runs with {@code PARTIAL_JSON} published the
 * INSERTs and nothing else.
 */
class PartialUpdateRowsFixtureTest {

    /**
     * The table of the fixture: {@code cdc39f.t_p}.
     */
    private static final String DB = "cdc39f";

    private static final String TABLE = "t_p";

    private static final String FILE = "binlog/mysql-bin.partial.000001";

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
        columns.add(column("name", 2, "VARCHAR(256)", false, true, 0));
        columns.add(column("qty", 3, "INT", false, false, 0));
        columns.add(column("extra", 4, "JSON", false, true, 0));
        // a JSON document is a binary value: the contract renders it as base64
        columns.get(3).setBinary(true);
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
        try (InputStream in =
                PartialUpdateRowsFixtureTest.class.getClassLoader().getResourceAsStream(FILE)) {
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
     * Replays the fixture and collects all the records produced by the router.
     *
     * @return the change records
     * @throws Exception when the replay fails
     */
    private static List<CdcRecord> replay() throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setBinlogFilename("mysql-bin.partial.000001");

        List<CdcRecord> records = new ArrayList<>();
        try (TableSchemaCache cache = new FixedCache(schema())) {
            BinlogEventRouter router = new BinlogEventRouter(config, tableMaps, cache);
            for (Event event : events(tableMaps)) {
                records.addAll(router.route(event));
            }
            assertEquals(0, router.schemaMismatch(), "the schema guard should not drop any event");
        }
        return records;
    }

    @Test
    @DisplayName("real binlog replay: the UPDATEs of the type 39 event are published")
    void publishesTheUpdates() throws Exception {
        List<CdcRecord> records = replay();

        assertEquals(3, records.size(), "the INSERT and the two UPDATEs have to be published: " + records.size());
        assertEquals(OpType.INSERT, records.get(0).getOp());
        assertEquals(OpType.UPDATE_AFTER, records.get(1).getOp());
        assertEquals(OpType.UPDATE_AFTER, records.get(2).getOp());
    }

    @Test
    @DisplayName("real binlog replay: the image after the change of the type 39 event is the row")
    void carriesTheImageAfterTheChange() throws Exception {
        List<CdcRecord> records = replay();

        CdcRecord update = records.get(1);
        assertEquals(DB, update.getDb());
        assertEquals(TABLE, update.getTable());
        assertEquals(1L, ((Number) update.getRow().get("id")).longValue());
        assertEquals("aa", update.getRow().get("name"));
        assertEquals(9, ((Number) update.getRow().get("qty")).intValue());

        // the image before the change
        assertEquals(7, ((Number) update.getBefore().get("qty")).intValue());

        // the key of the message
        assertEquals("v2:i1:1", update.getKey());
    }

    @Test
    @DisplayName("real binlog replay: the JSON column of the type 39 event is the document")
    void carriesTheJsonDocument() throws Exception {
        List<CdcRecord> records = replay();

        // the JSON column did not change: the document of the image after the change is the
        // document of the image before it (the diff of the binlog is empty)
        CdcRecord update = records.get(1);
        String extra = String.valueOf(update.getRow().get("extra"));
        byte[] document = Base64.getDecoder().decode(extra);
        assertEquals(0x00, document[0] & 0xFF, "the type marker of the MySQL binary JSON");
        assertEquals(
                update.getBefore().get("extra"),
                update.getRow().get("extra"),
                "the document did not change, so the two images carry the same document");
        assertTrue(
                new String(document, StandardCharsets.ISO_8859_1).contains("k1"),
                "the document is the binary JSON of MySQL: " + extra);
    }
}
