package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;

/**
 * The readiness of the capture: whether this process can do the work it has to do.
 *
 * <p>The readiness is not the same thing as the liveness: a standby in the HA mode waits for the
 * leader (that is what it is supposed to do, so it is ready), and a capture whose source is not
 * connected is not ready (it is alive, but it captures nothing).
 */
class ReadinessTest {

    /**
     * A capture that runs in the HA mode.
     *
     * @return the service
     */
    private static CaptureService standby() {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        CaptureService service = new CaptureService();
        service.setConfig(config);
        service.markStarted();
        return service;
    }

    @Test
    @DisplayName("a capture that has not started is not ready")
    void aCaptureThatHasNotStarted() {
        CaptureService service = new CaptureService();
        service.setConfig(new CaptureConfig());

        Map<String, Object> state = service.readiness();

        assertFalse((Boolean) state.get("ready"), "the capture is ready although it does not run");
        assertTrue(
                String.valueOf(state.get("reason")).contains("does not run"),
                "the reason does not say what is wrong: " + state.get("reason"));
        assertEquals("standalone", state.get("role"), "the role is wrong");
    }

    @Test
    @DisplayName("a standby that has not started is not ready")
    void aStandbyThatHasNotStarted() {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        CaptureService service = new CaptureService();
        service.setConfig(config);

        Map<String, Object> state = service.readiness();

        assertFalse((Boolean) state.get("ready"), "the standby is ready although the capture does not run");
        assertEquals("standby", state.get("role"), "the role is wrong");
        assertTrue(
                String.valueOf(state.get("reason")).contains("does not run"),
                "the reason does not say what is wrong: " + state.get("reason"));
    }

    @Test
    @DisplayName("a standby waits for the leader: it is ready")
    void aStandbyIsReady() {
        CaptureService service = standby();

        Map<String, Object> state = service.readiness();

        assertTrue((Boolean) state.get("ready"), "the standby is not ready: it is waiting for the leader");
        assertEquals("standby", state.get("role"), "the role is wrong");
        assertTrue(
                String.valueOf(state.get("reason")).contains("standby"),
                "the reason does not say that the capture waits: " + state.get("reason"));
    }

    @Test
    @DisplayName("a standby whose takeover keeps failing is not ready")
    void aStandbyWhoseTakeoverFails() {
        CaptureService service = standby();

        // A takeover can fail for a short moment: the standby is still ready, the next attempt
        // may succeed.
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));
        assertTrue((Boolean) service.readiness().get("ready"), "the standby is not ready after two failures");

        // The failures pile up: the standby is not waiting for a leader any more, it is broken.
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));

        Map<String, Object> state = service.readiness();
        assertFalse((Boolean) state.get("ready"), "the standby is ready although its takeover keeps failing");
        assertTrue(
                String.valueOf(state.get("reason")).contains("the source does not answer"),
                "the reason does not say what is wrong: " + state.get("reason"));
    }

    @Test
    @DisplayName("the failures of the takeovers are forgotten when another leader holds the lock")
    void theFailuresAreForgotten() {
        CaptureService service = standby();
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));
        service.noteTheTakeoverFailure(new IllegalStateException("the source does not answer"));
        assertFalse((Boolean) service.readiness().get("ready"), "the standby is ready although it is broken");

        // Another leader holds the lock: this process waits for it, and what happened before is
        // not its state any more.
        service.forgetTheTakeoverFailures();

        assertTrue((Boolean) service.readiness().get("ready"), "the standby is not ready although it waits");
    }

    @Test
    @DisplayName("a leader whose source is not connected is not ready")
    void aLeaderWithoutTheSource() {
        assertTrue(
                CaptureService.isReady(true, true, true, true, true, true, 0), "a leader that captures is not ready");
        assertFalse(
                CaptureService.isReady(true, true, true, true, false, true, 0), "a leader without a source is ready");
        assertFalse(
                CaptureService.isReady(true, true, true, false, false, true, 0), "a leader that does not run is ready");
        assertFalse(
                CaptureService.isReady(false, false, true, false, false, true, 0),
                "a capture that does not run is ready");
        assertTrue(
                CaptureService.isReady(false, false, true, true, true, true, 0),
                "a capture that captures is not ready");
        assertFalse(
                CaptureService.isReady(true, false, false, false, false, true, 0),
                "a capture that does not run is ready");
    }

    @Test
    @DisplayName("a capture whose publisher does not deliver any more is not ready")
    void aCaptureWhosePublisherDoesNotDeliver() {
        // The publisher is the thread that sends the changes to the queue. When it stops (the
        // offset write was refused, the offset storage was reset), it never delivers again: the
        // capture reads the binlog and fills the queue, but nothing goes out.
        assertFalse(
                CaptureService.isReady(false, false, true, true, true, false, 0),
                "a capture whose publisher does not deliver is ready");
        assertFalse(
                CaptureService.isReady(true, true, true, true, true, false, 0),
                "a leader whose publisher does not deliver is ready");
        assertTrue(
                CaptureService.isReady(true, false, true, false, false, false, 0),
                "a standby is not ready although it waits for the leader");
    }

    @Test
    @DisplayName("the reason of the readiness says what is wrong")
    void theReasonSaysWhatIsWrong() {
        assertTrue(
                CaptureService.readinessReason(false, false, false, false, false, "", 0, "")
                        .contains("does not run"),
                "the reason does not say that the capture does not run");
        assertTrue(
                CaptureService.readinessReason(false, false, true, true, false, "", 0, "")
                        .contains("not connected"),
                "the reason does not say that the source is not connected");
        assertTrue(
                CaptureService.readinessReason(true, false, true, false, false, "", 0, "")
                        .contains("standby"),
                "the reason does not say that the capture waits for the leader");
        assertTrue(
                CaptureService.readinessReason(true, false, true, false, false, "", 3, "the storage is broken")
                        .contains("the storage is broken"),
                "the reason does not say why the takeover fails");
        assertTrue(
                CaptureService.readinessReason(false, false, true, true, true, "the publisher does not deliver", 0, "")
                        .contains("publisher"),
                "the reason does not say that the publisher does not deliver");
    }

    @Test
    @DisplayName("a capture whose publisher stopped is not ready")
    void aCaptureWhosePublisherStopped() throws InterruptedException {
        CaptureService service = new CaptureService();
        service.setConfig(new CaptureConfig());
        service.markStarted();
        // The publisher was fenced: the offset write was refused, so it does not deliver any more
        ArrayBlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CapturePublisher publisher =
                new CapturePublisher(queue, new SilentProducer(), Env.PROD, new FencedOffsetStore());
        publisher.start();
        try {
            queue.put(batch());
            // The publisher stops delivering when the offset write is refused: the test waits for
            // the stop, and not only for the fence (the publisher is fenced a moment before it
            // stops, and the state of the capture is read after it).
            assertTrue(await(() -> !publisher.isRunning()), "the publisher did not stop after it was fenced");
            service.setPublisher(publisher);

            Map<String, Object> state = service.readiness();

            assertFalse((Boolean) state.get("ready"), "the capture is ready although its publisher does not deliver");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("publisher"),
                    "the reason does not say what is wrong: " + state.get("reason"));
        } finally {
            publisher.stop(1_000L, false);
        }
    }

    @Test
    @DisplayName("the status tells whether the publisher delivers")
    void theStatusTellsWhetherThePublisherDelivers() throws InterruptedException {
        CaptureService service = new CaptureService();
        service.setConfig(new CaptureConfig());
        service.markStarted();

        assertEquals(false, service.status().get("publishing"), "a capture without a publisher delivers");

        ArrayBlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CapturePublisher publisher =
                new CapturePublisher(queue, new SilentProducer(), Env.PROD, new FencedOffsetStore());
        publisher.start();
        try {
            queue.put(batch());
            // The publisher stops delivering when the offset write is refused: the test waits for
            // the stop, and not only for the fence (the publisher is fenced a moment before it
            // stops, and the state of the capture is read after it).
            assertTrue(await(() -> !publisher.isRunning()), "the publisher did not stop after it was fenced");
            service.setPublisher(publisher);

            assertEquals(false, service.status().get("publishing"), "a publisher that stopped delivers");
        } finally {
            publisher.stop(1_000L, false);
        }
    }

    @Test
    @DisplayName("a capture whose publisher stopped because a message will never be delivered is not ready")
    void aCaptureWhosePublisherStoppedForGood() throws InterruptedException {
        CaptureService service = new CaptureService();
        service.setConfig(new CaptureConfig());
        service.markStarted();
        // The broker refused a record for good: the publisher stops instead of retrying it for
        // ever, and the capture is not ready then.
        ArrayBlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CapturePublisher publisher =
                new CapturePublisher(queue, new RefusingProducer(), Env.PROD, new SilentOffsetStore());
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> !publisher.isRunning()), "the publisher did not stop");
            service.setPublisher(publisher);

            Map<String, Object> state = service.readiness();

            assertFalse((Boolean) state.get("ready"), "the capture is ready although its publisher does not deliver");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("never be delivered"),
                    "the reason does not say what is wrong: " + state.get("reason"));
        } finally {
            publisher.stop(1_000L, false);
        }
    }

    /**
     * A batch that the publisher delivers.
     *
     * @return the batch
     */
    private static RecordBatch batch() {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.getRow().put("id", 1L);
        return new RecordBatch(List.of(record), new BinlogOffset("mysql-bin.000001", 200L));
    }

    /**
     * Waits for a condition.
     *
     * @param condition the condition
     * @return whether the condition became true
     */
    private static boolean await(BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            try {
                Thread.sleep(20L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return condition.getAsBoolean();
    }

    /**
     * A producer that accepts everything.
     */
    private static class SilentProducer implements MqProducer {

        @Override
        public void send(MqMessage message) {}

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    /**
     * A producer whose record will never be delivered: the broker refuses it for good.
     */
    private static class RefusingProducer implements MqProducer {

        private volatile MqMessage last;

        @Override
        public void send(MqMessage message) {
            last = message;
        }

        @Override
        public void flush() {
            throw new UndeliverableMessageException(last, "the record is too big for the broker", null);
        }

        @Override
        public void close() {}
    }

    /**
     * An offset storage that refuses the write: the leadership has been taken over.
     */
    private static class FencedOffsetStore implements OffsetStore {

        @Override
        public BinlogOffset load() {
            return null;
        }

        @Override
        public void save(BinlogOffset offset) {
            throw new OffsetFencedException("the leadership has been taken over");
        }

        @Override
        public long beginTerm() {
            return 1L;
        }

        @Override
        public String type() {
            return "fenced";
        }
    }

    /**
     * An offset storage that writes everything it is given.
     */
    private static class SilentOffsetStore implements OffsetStore {

        @Override
        public BinlogOffset load() {
            return null;
        }

        @Override
        public void save(BinlogOffset offset) {}

        @Override
        public long beginTerm() {
            return 1L;
        }

        @Override
        public String type() {
            return "silent";
        }
    }
}
