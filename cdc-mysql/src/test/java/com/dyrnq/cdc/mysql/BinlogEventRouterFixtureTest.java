package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;

/**
 * Replays {@link BinlogEventRouter} with <b>a real MySQL 8.0.46 binlog file</b>.
 *
 * <p>The fixture {@code binlog/mysql-bin.000003} was dumped straight out of the local MySQL,
 * its content is in this order:
 * <pre>
 * CREATE DATABASE cdc_fix                       → DDL (there is no XID event after it)
 * CREATE TABLE cdc_fix.t_order (...)            → DDL (there is no XID event after it)
 * INSERT A001                                   → op=0
 * UPDATE A001                                   → op=2 (there is <b>no</b> op=1)
 * BEGIN; INSERT A002; INSERT A003; COMMIT      → two op=0, the same transaction
 * DELETE A002                                   → op=3
 * ALTER TABLE t_order ADD INDEX idx_status     → DDL (the column count does not change,
 *                                                  there must be no misalignment)
 * INSERT A004                                   → op=0
 * </pre>
 *
 * <p>The purpose of this test is to nail down the two real MySQL semantics of the
 * "transaction boundary" and of the "DDL without an XID": the earlier implementation opened the
 * transaction on a GTID event, so a pure DDL (which has no XID) would stay stuck in the
 * transaction buffer and be dropped.
 */
class BinlogEventRouterFixtureTest {

    @BeforeAll
    static void setUp() {
        BinlogFixture.setUp();
    }

    @AfterAll
    static void tearDown() {
        BinlogFixture.tearDown();
    }

    /**
     * Replays the fixture and collects all the records produced by the router.
     *
     * @return the change records
     * @throws Exception when the replay fails
     */
    private static List<CdcRecord> replay() throws Exception {
        return replay(BinlogFixture.config());
    }

    /**
     * Replays the fixture and collects all the records produced by the router.
     *
     * @param config the capture configuration
     * @return the change records
     * @throws Exception when the replay fails
     */
    private static List<CdcRecord> replay(MySqlSourceConfig config) throws Exception {
        TableMapRegistry tableMaps = new TableMapRegistry();

        List<CdcRecord> records = new ArrayList<>();
        try (TableSchemaCache cache =
                new TableSchemaCache(BinlogFixture.url(), BinlogFixture.USER, BinlogFixture.PASSWORD)) {
            BinlogEventRouter router = new BinlogEventRouter(config, tableMaps, cache);
            for (Event event : BinlogFixture.events(tableMaps)) {
                records.addAll(router.route(event));
            }
            assertEquals(0, router.schemaMismatch(), "the schema guard should not drop any event");
        }
        return records;
    }

    @Test
    @DisplayName("real binlog replay: the op sequence is 4/4/0/2/0/0/3/4/0")
    void replaysRealBinlog() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = replay();

        assertEquals(9, records.size(), "unexpected record count: " + describe(records));

        // The three DDL of CREATE DATABASE / CREATE TABLE / ALTER TABLE
        assertEquals(OpType.DDL, records.get(0).getOp());
        assertEquals(OpType.DDL, records.get(1).getOp());
        assertEquals(OpType.DDL, records.get(7).getOp());

        // INSERT
        assertEquals(OpType.INSERT, records.get(2).getOp());
        // An UPDATE only produces op=2, it does not produce op=1
        assertEquals(OpType.UPDATE_AFTER, records.get(3).getOp());
        // The two INSERT of the same transaction
        assertEquals(OpType.INSERT, records.get(4).getOp());
        assertEquals(OpType.INSERT, records.get(5).getOp());
        // DELETE
        assertEquals(OpType.DELETE, records.get(6).getOp());
        // The INSERT after the DDL
        assertEquals(OpType.INSERT, records.get(8).getOp());

        // There is no UPDATE_BEFORE at all
        assertTrue(records.stream().noneMatch(r -> r.getOp() == OpType.UPDATE_BEFORE));
    }

    @Test
    @DisplayName("real binlog replay: the numbers, the times and the binaries are rendered as the contract says")
    void rendersValues() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = replay();
        CdcRecord insert = records.get(2);

        assertEquals(BinlogFixture.DB, insert.getDb());
        assertEquals(BinlogFixture.TABLE, insert.getTable());

        // A DECIMAL must be an exact decimal, it must never become a scientific notation
        assertEquals(new java.math.BigDecimal("12345.6789"), insert.getRow().get("amount"));
        // An unsigned BIGINT (a BigInteger on the Java side, exactly the same as a Long on the JSON side)
        assertEquals(1L, ((Number) insert.getRow().get("id")).longValue());
        // DATETIME(3) → ISO (an fsp>0 is always padded to 6 decimals and carries the Z)
        assertEquals("2024-01-15T13:45:30.123000Z", insert.getRow().get("born_at"));
        // DATE
        assertEquals("2024-01-15", insert.getRow().get("pay_date"));
        // TIME(3)
        assertEquals("13:45:30.123000Z", insert.getRow().get("biz_time"));
        // VARBINARY → base64
        assertEquals("3q2+7w==", insert.getRow().get("payload"));
        // A JSON is the "binary JSON" of MySQL in the binlog, the contract requires it to be
        // rendered as base64
        String extraB64 = String.valueOf(insert.getRow().get("extra"));
        byte[] extraRaw = java.util.Base64.getDecoder().decode(extraB64);
        assertEquals(0x00, extraRaw[0] & 0xFF, "the type marker of the MySQL binary JSON");
        // ENUM → string
        assertEquals("new", insert.getRow().get("status"));

        // The primary key makes the message key
        assertEquals("v2:i1:1", insert.getKey());

        // The event timestamp must be in milliseconds (the connector's EventHeaderV4Deserializer
        // has already multiplied it by 1000; multiplying it once more in the router would turn
        // it into microseconds)
        assertTrue(
                insert.getTs() > 1_700_000_000_000L, "the event timestamp is not in milliseconds: " + insert.getTs());
        assertTrue(
                insert.getTs() < 4_000_000_000_000L, "the event timestamp is not in milliseconds: " + insert.getTs());
    }

    @Test
    @DisplayName("real binlog replay: an UPDATE publishes the image after the change and the image before it")
    void updateCarriesAfterImage() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = replay();
        CdcRecord update = records.get(3);

        assertEquals(OpType.UPDATE_AFTER, update.getOp());
        assertEquals(new java.math.BigDecimal("999.0001"), update.getRow().get("amount"));
        assertEquals(9, update.getRow().get("qty"));
        assertEquals("paid", update.getRow().get("status"));

        // The image before the change: it tells the sink which row the update replaces
        assertEquals(new java.math.BigDecimal("12345.6789"), update.getBefore().get("amount"));
        assertEquals("new", update.getBefore().get("status"));
        assertEquals("v2:i1:1", update.getBeforeKey(), "the key before the change is the key of the old row");
        assertEquals("v2:i1:1", update.getKey(), "the key of the message is the key of the row after the change");
    }

    @Test
    @DisplayName("real binlog replay: a DDL record carries the raw statement and is not lost even without an XID")
    void ddlIsNotLost() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = replay();

        CdcRecord createTable = records.get(1);
        assertEquals(OpType.DDL, createTable.getOp());
        assertEquals(BinlogFixture.DB, createTable.getDb());
        assertEquals(BinlogFixture.TABLE, createTable.getTable());
        assertTrue(createTable.getDdl().startsWith("CREATE TABLE"), createTable.getDdl());

        // A database level DDL: it has no table, but the database name has to be parsed out of the SQL
        CdcRecord createDb = records.get(0);
        assertEquals(OpType.DDL, createDb.getOp());
        assertEquals(BinlogFixture.DB, createDb.getDb());
        assertEquals("", createDb.getTable());
        assertTrue(createDb.getDdl().startsWith("CREATE DATABASE"), createDb.getDdl());
    }

    @Test
    @DisplayName("real binlog replay: include-databases filters the DDL as well")
    void filtersDdlByDatabase() throws Exception {
        Assumptions.assumeTrue(BinlogFixture.available(), "the local MySQL is unavailable, skipping");

        MySqlSourceConfig config = BinlogFixture.config();
        config.setIncludeDatabases(Set.of("some_other_db"));

        List<CdcRecord> records = replay(config);

        assertTrue(
                records.isEmpty(),
                "a database outside include-databases must not produce a DDL either: " + describe(records));
    }

    private static String describe(List<CdcRecord> records) {
        StringBuilder sb = new StringBuilder("[");
        for (CdcRecord r : records) {
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(r.getOp()).append('/').append(r.getDb()).append('.').append(r.getTable());
        }
        return sb.append(']').toString();
    }
}
