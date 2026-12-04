package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;

/**
 * The heartbeat of the source: the event that proves that the connection is alive.
 *
 * <p>The source sends a heartbeat every "heartbeat-interval" milliseconds, even when nobody
 * writes to the database. The heartbeat carries no data: the router has to let it pass without
 * producing a record and without failing, and the position of the stream has to follow it - the
 * capture reconnects at that position when the connection breaks.
 *
 * <p>The heartbeat of a quiet source carries the <b>same</b> position again and again (the end of
 * the log does not move when nobody writes to it). That is why the capture cannot tell a quiet
 * source from a broken connection with the position of the stream: it counts the events.
 */
class HeartbeatEventTest {

    @Test
    @DisplayName("the heartbeat of the source produces no record and does not break the router")
    void theHeartbeatProducesNoRecord() {
        BinlogEventRouter router = router();

        List<CdcRecord> records = router.route(heartbeat(4321L));

        assertTrue(records.isEmpty(), "the heartbeat of the source must not produce a record");
        assertEquals(4321L, router.lastPosition(), "the position of the stream must follow the heartbeat");
    }

    @Test
    @DisplayName("the reconnect after a heartbeat resumes at the position of the heartbeat")
    void theReconnectAfterAHeartbeatResumesAtItsPosition() {
        BinlogEventRouter router = router();
        router.route(heartbeat(4321L));

        BinlogOffset offset = router.resumeOffset();

        assertEquals("binlog.000001", offset.getFile());
        assertEquals(4321L, offset.getPosition(), "the reconnect must go on where the heartbeat stopped the stream");
    }

    /**
     * @return a router that reads the file/pos mode (no GTID set)
     */
    private static BinlogEventRouter router() {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setBinlogFilename("binlog.000001");
        config.setBinlogPosition(4L);
        return new BinlogEventRouter(config, new TableMapRegistry(), null);
    }

    /**
     * Builds the heartbeat of the source.
     *
     * @param nextPosition the position the heartbeat carries (the end of the log of the source)
     * @return the event
     */
    private static Event heartbeat(long nextPosition) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(EventType.HEARTBEAT);
        header.setServerId(1L);
        header.setTimestamp(1_700_000_000_000L);
        header.setEventLength(19L);
        header.setNextPosition(nextPosition);
        // the heartbeat of the source carries no data at all
        return new Event(header, null);
    }
}
