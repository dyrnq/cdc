package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;

/**
 * The schema cache of every table of a rename is invalidated.
 *
 * <p>A rename may name several tables at a time: {@code RENAME TABLE a TO b, c TO d}. Only the
 * first one used to be invalidated, so the rows of the other tables were decoded against the
 * columns of another table: the values were silently misaligned.
 */
class BinlogEventRouterRenameTest {

    @Test
    @DisplayName("the schema cache of every renamed table is invalidated")
    void everyRenamedTableIsInvalidated() throws Exception {
        RecordingCache cache = new RecordingCache();

        List<CdcRecord> records = route(cache, "RENAME TABLE t_order TO t_order_v2, t_customer TO t_customer_v2");

        assertEquals(1, records.size(), "the rename was not published");
        assertEquals(
                List.of("demo.t_order", "demo.t_order_v2", "demo.t_customer", "demo.t_customer_v2"), cache.invalidated);
    }

    @Test
    @DisplayName("the schema cache of a table that is renamed is invalidated")
    void theTableOfARenameIsInvalidated() throws Exception {
        RecordingCache cache = new RecordingCache();

        route(cache, "RENAME TABLE t_order TO t_order_v2");

        assertEquals(List.of("demo.t_order", "demo.t_order_v2"), cache.invalidated);
    }

    /**
     * Routes one statement of the binlog.
     *
     * @param cache the cache of the schemas
     * @param sql   the statement of the Query event
     * @return the records that the statement produced
     * @throws Exception when the statement cannot be routed
     */
    private static List<CdcRecord> route(RecordingCache cache, String sql) throws Exception {
        MySqlSourceConfig config = new MySqlSourceConfig();
        BinlogEventRouter router = new BinlogEventRouter(config, new TableMapRegistry(), cache);

        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.QUERY);
        header.setTimestamp(1700000000000L);
        header.setNextPosition(100L);

        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        data.setDatabase("demo");

        return router.route(new Event(header, data));
    }

    /**
     * A cache of the schemas that remembers what was invalidated.
     */
    private static final class RecordingCache extends TableSchemaCache {

        /**
         * The tables whose schema was invalidated.
         */
        private final List<String> invalidated = new ArrayList<>();

        RecordingCache() {
            super("jdbc:mysql://127.0.0.1:1/none", "root", "root");
        }

        @Override
        public void invalidate(String db, String table) {
            invalidated.add(db + "." + table);
        }
    }
}
