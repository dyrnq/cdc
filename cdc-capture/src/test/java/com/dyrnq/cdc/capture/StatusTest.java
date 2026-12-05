package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetStore;

/**
 * The status of the capture: what the operator sees when something goes wrong.
 *
 * <p>The role alone does not say enough: a standby that waits for the leader and a standby whose
 * takeover keeps failing are both a standby. The phase tells them apart, and the epoch and the
 * offset that are <b>stored</b> tell where the stream is, and not only where this process thinks
 * it is.
 */
class StatusTest {

    /**
     * A capture that runs in the HA mode.
     *
     * @param store the offset storage of the capture
     * @return the service
     */
    private static CaptureService service(OffsetStore store) {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        CaptureService service = new CaptureService();
        service.setConfig(config);
        service.setOffsetStore(store);
        service.markStarted();
        return service;
    }

    /**
     * The HA part of the status.
     *
     * @param service the capture
     * @return the status of the HA mode
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> ha(CaptureService service) {
        Map<String, Object> status = service.status();
        return (Map<String, Object>) status.get("ha");
    }

    @Test
    @DisplayName("the status tells what the capture is doing")
    void theStatusTellsThePhase() {
        CaptureService service = service(new StubOffsetStore());

        Map<String, Object> ha = ha(service);
        assertEquals("standby", ha.get("role"), "the role is wrong");
        assertEquals("waiting", ha.get("phase"), "a standby that waits is not a waiting capture");

        // The lock is taken: the capture takes over (it reads the offset and it connects to the
        // source).
        service.noteTheTakeoverStarted();
        assertEquals("taking-over", ha(service).get("phase"), "the takeover is not visible");

        // The pipeline is up: the capture captures.
        service.noteTheCaptureStarted();
        assertEquals("capturing", ha(service).get("phase"), "the capture is not visible");

        // The leadership is lost: the capture does not capture any more.
        service.noteTheLeadershipLost();
        assertEquals("fenced", ha(service).get("phase"), "the loss of the leadership is not visible");
    }

    @Test
    @DisplayName("the status tells the epoch and the offset that are stored")
    void theStatusTellsTheStoredState() {
        StubOffsetStore store = new StubOffsetStore();
        store.storedEpoch = 57L;
        store.offset = new BinlogOffset("mysql-bin.000004", 25969, "", 0L);
        CaptureService service = service(store);

        Map<String, Object> status = service.status();
        Map<String, Object> ha = ha(service);

        assertEquals("mysql-bin.000004:25969", status.get("storedOffset"), "the stored offset is wrong");
        assertEquals(57L, ha.get("storedEpoch"), "the stored epoch is wrong");
        // This process has not taken a term: it is a standby.
        assertEquals(0L, ha.get("epoch"), "the epoch of the process is wrong");
    }

    @Test
    @DisplayName("a storage that cannot be read does not break the status")
    void aBrokenStorageDoesNotBreakTheStatus() {
        StubOffsetStore store = new StubOffsetStore();
        store.broken = true;
        CaptureService service = service(store);

        Map<String, Object> status = service.status();

        assertNull(status.get("storedOffset"), "the status claims that there is an offset");
        assertNotNull(status.get("storedOffsetError"), "the status does not say that the storage is broken");
        assertNotNull(status.get("storedEpochError"), "the status does not say that the storage is broken");
    }

    @Test
    @DisplayName("the status counts the attempts of the election")
    void theStatusCountsTheElectionAttempts() {
        CaptureService service = service(new StubOffsetStore());

        Map<String, Object> ha = ha(service);
        assertEquals(0L, ha.get("electionAttempts"), "the attempts are counted before any");

        service.noteTheElectionAttempt();
        assertEquals(1L, ha(service).get("electionAttempts"), "the attempt is not counted");
        assertTrue((Long) ha(service).get("lastElectionAt") > 0L, "the attempt is not dated");

        service.noteTheElectionFailure(new IllegalStateException("the election is not reachable"));
        assertTrue(
                String.valueOf(ha(service).get("lastElectionError")).contains("not reachable"),
                "the reason of the failure is not in the status: " + ha(service).get("lastElectionError"));
    }

    @Test
    @DisplayName("a capture that delivered nothing does not own a position")
    void aCaptureThatDeliveredNothingOwnsNoPosition() {
        CaptureService service = service(new StubOffsetStore());

        Map<String, Object> status = service.status();

        assertNull(status.get("lastOffset"), "the status claims an offset that was never delivered");
        assertEquals(0L, status.get("lastDeliveryAt"), "the status claims a delivery that never happened");
    }

    /**
     * An offset storage that holds what the test needs: an offset, a term, or a failure.
     */
    private static class StubOffsetStore implements OffsetStore {

        private BinlogOffset offset;

        /**
         * The term of this process.
         */
        private long epoch;

        /**
         * The term that is stored.
         */
        private long storedEpoch;

        private boolean broken;

        @Override
        public BinlogOffset load() {
            if (broken) {
                throw new IllegalStateException("the storage cannot be read");
            }
            return offset;
        }

        @Override
        public void save(BinlogOffset offset) {
            this.offset = offset;
        }

        @Override
        public long beginTerm() {
            return ++epoch;
        }

        @Override
        public String type() {
            return "stub";
        }

        @Override
        public long epoch() {
            return epoch;
        }

        @Override
        public long currentEpoch() {
            if (broken) {
                throw new IllegalStateException("the storage cannot be read");
            }
            return storedEpoch;
        }

        @Override
        public boolean shared() {
            return true;
        }
    }
}
