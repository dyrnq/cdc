package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.offset.OffsetStore;

/**
 * The rules of the takeover of the capture: the term of the shared storage is taken only when the
 * leadership is still held, and a takeover that fails leaves nothing behind.
 */
class TakeoverTest {

    @Test
    @DisplayName("the term of the shared storage is not taken when the leadership was lost")
    void theTermIsNotTakenWhenTheLeadershipWasLost() {
        List<String> calls = new ArrayList<>();
        OffsetStore store = new RecordingOffsetStore(calls);

        assertThrows(
                CaptureService.LeadershipLostException.class,
                () -> CaptureService.startTerm(store, store::load, () -> false));

        assertEquals(List.of("load"), calls, "the term was taken: the fencing token of the storage was stolen");
    }

    @Test
    @DisplayName("the leadership is checked between the position and the term")
    void theLeadershipIsCheckedBetweenThePositionAndTheTerm() {
        List<String> calls = new ArrayList<>();
        OffsetStore store = new RecordingOffsetStore(calls);

        long epoch = CaptureService.startTerm(store, store::load, () -> {
            calls.add("verify");
            return true;
        });

        assertEquals(List.of("load", "verify", "beginTerm"), calls, "the leadership has to be checked before the term");
        assertEquals(1L, epoch);
    }

    @Test
    @DisplayName("the term is taken when the leadership is still held")
    void theTermIsTakenWhenTheLeadershipIsHeld() {
        List<String> calls = new ArrayList<>();
        OffsetStore store = new RecordingOffsetStore(calls);

        long epoch = CaptureService.startTerm(store, store::load, () -> true);

        assertEquals(List.of("load", "beginTerm"), calls);
        assertEquals(1L, epoch);
    }

    @Test
    @DisplayName("the lock of the election is given to the storage")
    void theLockOfTheElectionIsGivenToTheStorage() {
        List<String> calls = new ArrayList<>();
        OffsetStore store = new RecordingOffsetStore(calls);
        LeadershipLock lock = new LeadershipLock("redis", "127.0.0.1:6379/0#cdc", "cdc:lock:cdc-capture", "token");

        CaptureService.startTerm(store, store::load, () -> true, lock);

        assertEquals(
                List.of("load", "beginTerm:cdc:lock:cdc-capture"),
                calls,
                "the storage has to know the lock of the election: it checks it when it takes the token");
    }

    @Test
    @DisplayName("a takeover that fails leaves no producer and no publisher behind")
    void aFailedTakeoverLeavesNothingBehind() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        queue.put(batch());
        FakeProducer producer = new FakeProducer();
        CapturePublisher publisher =
                new CapturePublisher(queue, producer, Env.PROD, new RecordingOffsetStore(new ArrayList<>()));
        publisher.start();
        assertTrue(publisher.isRunning(), "the publisher was not started");

        CaptureService.rollbackPipelineParts(null, publisher, producer, queue);

        assertTrue(producer.closed.get(), "the connection of the producer was not closed");
        assertFalse(publisher.isRunning(), "the publisher thread was left running");
        assertEquals(0, queue.size(), "the batches of the term that failed are still queued");
    }

    private static RecordBatch batch() {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.getRow().put("id", 1L);
        record.setOffset(new BinlogOffset("mysql-bin.000001", 100L));
        return new RecordBatch(List.of(record), new BinlogOffset("mysql-bin.000001", 100L));
    }

    /**
     * A storage that records the calls it receives.
     */
    private static final class RecordingOffsetStore implements OffsetStore {

        private final List<String> calls;

        RecordingOffsetStore(List<String> calls) {
            this.calls = calls;
        }

        @Override
        public BinlogOffset load() {
            calls.add("load");
            return null;
        }

        @Override
        public void save(BinlogOffset offset) {
            calls.add("save");
        }

        @Override
        public long beginTerm() {
            calls.add("beginTerm");
            return 1L;
        }

        @Override
        public long beginTerm(LeadershipLock lock) {
            if (lock == null) {
                return beginTerm();
            }
            calls.add("beginTerm:" + lock.key());
            return 1L;
        }

        @Override
        public String type() {
            return "recording";
        }

        @Override
        public void close() {}
    }

    /**
     * A producer that remembers whether it was closed.
     */
    private static final class FakeProducer implements MqProducer {

        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public void send(MqMessage message) {}

        @Override
        public void flush() {}

        @Override
        public void close() {
            closed.set(true);
        }
    }
}
