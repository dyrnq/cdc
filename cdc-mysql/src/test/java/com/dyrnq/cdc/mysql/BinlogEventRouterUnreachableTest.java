package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.Collections;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;

/**
 * The source does not answer: the rows of the position are not consumed.
 *
 * <p>The situation: the capture reads the binlog of a source that becomes unreachable (a network
 * partition, a restart of the server, a saturated link). The rows of the position cannot be
 * decoded without the schema of their table, so they must not be consumed: the connection is cut
 * and the rows are read again when the source answers.
 *
 * <p>Dropping them instead would lose the data: the offset moves past the rows that were not
 * published, and they are never read again.
 */
class BinlogEventRouterUnreachableTest {

    private static final String DB = "demo";

    private static final String TABLE = "t_order";

    private static final long TABLE_ID = 4711L;

    /**
     * The position of which the transaction of the row starts.
     */
    private static final long TX_START = 100L;

    /**
     * The position of the event that follows the BEGIN.
     */
    private static final long AFTER_BEGIN = 200L;

    /**
     * The position of the event that follows the DDL.
     */
    private static final long AFTER_DDL = 300L;

    /**
     * A schema cache whose source does not answer.
     */
    private static class UnreachableCache extends TableSchemaCache {

        UnreachableCache() {
            super("jdbc:mysql://127.0.0.1:1/" + DB, "cdc", "cdc");
        }

        @Override
        public TableSchema get(String db, String table) throws SQLException {
            throw new SQLException("Communications link failure");
        }
    }

    /**
     * The TABLE_MAP of the table of the position.
     */
    private static TableMapEventData tableMap() {
        TableMapEventData data = new TableMapEventData();
        data.setDatabase(DB);
        data.setTable(TABLE);
        data.setTableId(TABLE_ID);
        data.setColumnTypes(new byte[] {8, 15, -10, 3, 15});
        data.setColumnMetadata(new int[] {0, 256, 1042, 0, 0});
        return data;
    }

    /**
     * The BEGIN of the transaction of the row.
     */
    private static Event begin() {
        QueryEventData data = new QueryEventData();
        data.setSql("BEGIN");
        data.setDatabase(DB);
        return event(EventType.QUERY, data, TX_START, AFTER_BEGIN);
    }

    /**
     * A DDL: it is committed on its own, so no transaction is open after it.
     */
    private static Event createTable() {
        QueryEventData data = new QueryEventData();
        data.setSql("CREATE TABLE t_order (id BIGINT PRIMARY KEY)");
        data.setDatabase(DB);
        return event(EventType.QUERY, data, 200L, AFTER_DDL);
    }

    /**
     * The row of the transaction.
     */
    private static Event writeRows() {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(TABLE_ID);
        data.setRows(Collections.singletonList(new Serializable[] {1L, "A001", new BigDecimal("12.3456"), 3, "n1"}));
        return event(EventType.EXT_WRITE_ROWS, data, AFTER_DDL, 400L);
    }

    private static Event event(
            EventType type, com.github.shyiko.mysql.binlog.event.EventData data, long position, long nextPosition) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(1700000000000L);
        header.setServerId(10001L);
        // the position of an event is the position that follows it minus its length
        header.setEventLength((int) (nextPosition - position));
        header.setNextPosition(nextPosition);
        return new Event(header, data);
    }

    /**
     * The router of the cell, with a source that does not answer.
     */
    private static BinlogEventRouter router() {
        TableMapRegistry tableMaps = new TableMapRegistry();
        tableMaps.raw().put(TABLE_ID, tableMap());
        return new BinlogEventRouter(new MySqlSourceConfig(), tableMaps, new UnreachableCache());
    }

    @Test
    @DisplayName("the rows are not consumed when the schema of the source cannot be read")
    void doesNotConsumeTheRowsOfAnUnreachableSource() {
        BinlogEventRouter router = router();
        router.route(begin());

        assertThrows(
                SchemaUnavailableException.class,
                () -> router.route(writeRows()),
                "the capture has to know that the rows cannot be decoded");

        assertEquals(0, router.skippedRows(), "the rows are not dropped, they are read again later");
        assertEquals(0, router.schemaMismatch(), "an unreachable source is not a mismatch of the schema");

        // The position did not move past the row that could not be decoded
        assertEquals(
                AFTER_BEGIN, router.lastPosition(), "the position must not move past the row that was not decoded");
        BinlogOffset resume = router.resumeOffset();
        assertNotNull(resume, "the capture has to know where it has to go on");
        assertEquals(
                TX_START,
                resume.getPosition(),
                "the transaction has to be read again from its beginning, not from the middle");
    }

    @Test
    @DisplayName("a row that is not in a transaction is read again from its own position")
    void resumesAtTheEventThatCouldNotBeDecoded() {
        BinlogEventRouter router = router();
        // a DDL: it is committed on its own, so no transaction is open after it
        router.route(createTable());

        assertThrows(
                SchemaUnavailableException.class,
                () -> router.route(writeRows()),
                "the capture has to know that the rows cannot be decoded");

        assertEquals(AFTER_DDL, router.lastPosition(), "the position must not move past the row that was not decoded");
        BinlogOffset resume = router.resumeOffset();
        assertNotNull(resume, "the capture has to know where it has to go on");
        assertEquals(AFTER_DDL, resume.getPosition(), "the row that could not be decoded has to be read again");
    }
}
