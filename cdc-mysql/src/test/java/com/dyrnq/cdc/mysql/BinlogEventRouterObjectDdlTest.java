package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.OpType;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;

/**
 * The DDL that changes something else than a table is not published.
 *
 * <p>A DDL that names no table ({@code CREATE USER}, {@code CREATE VIEW},
 * {@code CREATE TRIGGER}, {@code CREATE FUNCTION}, {@code CREATE PROCEDURE},
 * {@code CREATE EVENT} ...) is not a change of the structure of a table. It used to be published
 * as a DDL of the database, and the sink applied it to the destination: a {@code CREATE USER} of
 * the source created a user of the destination.
 */
class BinlogEventRouterObjectDdlTest {

    @Test
    @DisplayName("a DDL that names no table is not published")
    void aDdlThatNamesNoTableIsNotPublished() throws Exception {
        assertTrue(route("CREATE USER 'x'@'%' IDENTIFIED BY 'p'").isEmpty(), "a CREATE USER was published");
        assertTrue(route("ALTER USER 'x'@'%' IDENTIFIED BY 'p'").isEmpty(), "an ALTER USER was published");
        assertTrue(route("DROP USER 'x'@'%'").isEmpty(), "a DROP USER was published");
        assertTrue(route("RENAME USER 'a'@'%' TO 'b'@'%'").isEmpty(), "a RENAME USER was published");
        assertTrue(route("CREATE VIEW v AS SELECT 1").isEmpty(), "a CREATE VIEW was published");
        assertTrue(route("DROP VIEW v").isEmpty(), "a DROP VIEW was published");
        assertTrue(
                route("CREATE TRIGGER trg BEFORE INSERT ON t FOR EACH ROW SET @x = 1")
                        .isEmpty(),
                "a CREATE TRIGGER was published");
        assertTrue(route("DROP TRIGGER trg").isEmpty(), "a DROP TRIGGER was published");
        assertTrue(route("CREATE FUNCTION f() RETURNS INT RETURN 1").isEmpty(), "a CREATE FUNCTION was published");
        assertTrue(route("DROP FUNCTION f").isEmpty(), "a DROP FUNCTION was published");
        assertTrue(route("CREATE PROCEDURE p() BEGIN END").isEmpty(), "a CREATE PROCEDURE was published");
        assertTrue(route("DROP PROCEDURE p").isEmpty(), "a DROP PROCEDURE was published");
        assertTrue(
                route("CREATE EVENT e ON SCHEDULE EVERY 1 HOUR DO SELECT 1").isEmpty(), "a CREATE EVENT was published");
        assertTrue(route("DROP EVENT e").isEmpty(), "a DROP EVENT was published");
    }

    @Test
    @DisplayName("the DDL of a table and the DDL of a database are published")
    void theDdlOfATableAndOfADatabaseArePublished() throws Exception {
        List<CdcRecord> table = route("CREATE TABLE t_order (id BIGINT)");
        assertEquals(1, table.size(), "the DDL of a table was not published");
        assertEquals(OpType.DDL, table.get(0).getOp());
        assertEquals("t_order", table.get(0).getTable());

        List<CdcRecord> database = route("CREATE DATABASE demo");
        assertEquals(1, database.size(), "the DDL of a database was not published");
        assertEquals(OpType.DDL, database.get(0).getOp());
        assertEquals("", database.get(0).getTable(), "a DDL of a database has no table");
    }

    /**
     * Routes one statement of the binlog.
     *
     * @param sql the statement of the Query event
     * @return the records that the statement produced
     * @throws Exception when the statement cannot be routed
     */
    private static List<CdcRecord> route(String sql) throws Exception {
        MySqlSourceConfig config = new MySqlSourceConfig();
        try (TableSchemaCache cache = new TableSchemaCache("jdbc:mysql://127.0.0.1:1/none", "root", "root")) {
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
    }
}
