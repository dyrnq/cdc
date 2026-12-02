package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.model.OpType;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;

/**
 * Unit tests of {@link CapturePublisher}, in particular the handling of a fenced offset write
 * (the leadership has been taken over by another replica).
 */
class CapturePublisherTest {

    /**
     * Waits for a condition, at most five seconds.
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

    private static RecordBatch batch() {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.getRow().put("id", 1L);
        record.getRow().put("order_no", "A001");
        record.setOffset(new BinlogOffset("mysql-bin.000001", 100L));
        return new RecordBatch(List.of(record), new BinlogOffset("mysql-bin.000001", 200L));
    }

    @Test
    @DisplayName("the offset is written after the batch has been delivered")
    void savesTheOffsetAfterTheDelivery() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CountingProducer producer = new CountingProducer();
        FakeOffsetStore store = new FakeOffsetStore();

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> store.saved != null), "the offset was not saved");
            assertEquals(1, producer.sends.get());
            assertEquals("mysql-bin.000001", store.saved.getFile());
            assertEquals(200L, store.saved.getPosition());
            assertTrue(publisher.publishedCount() >= 1);
        } finally {
            publisher.stop(2_000L, true);
        }
    }

    @Test
    @DisplayName("a fenced offset write stops the delivery immediately")
    void fencedOffsetStopsThePublisher() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CountingProducer producer = new CountingProducer();
        FakeOffsetStore store = new FakeOffsetStore();
        store.fenced = true;

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(publisher::isFenced), "the publisher was not fenced");

            // the batch was delivered once, but the offset write was rejected: the publisher
            // must not retry forever, it does not own the stream anymore
            assertEquals(1, producer.sends.get());
            assertEquals(1, store.saveAttempts.get());
        } finally {
            publisher.stop(2_000L, false);
        }
    }

    @Test
    @DisplayName("a batch that was polled after the loss of the leadership is not delivered")
    void aBatchThatWasPolledAfterTheLossOfTheLeadershipIsNotDelivered() throws Exception {
        // The queue holds the batch back until the test releases it, so that the batch is
        // polled after the leadership has been lost
        ReleasableQueue queue = new ReleasableQueue();
        CountingProducer producer = new CountingProducer();
        FakeOffsetStore store = new FakeOffsetStore();

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            assertTrue(queue.entered.await(5, TimeUnit.SECONDS), "the publisher did not poll");

            // the leadership is lost: the batches that are still queued are not delivered, the
            // new leader replays them from the shared offset
            publisher.stop(1L, false);

            queue.put(batch());
            queue.release();
            assertTrue(queue.polled.await(5, TimeUnit.SECONDS), "the batch was not polled");

            // the publisher gives the batch up and stops
            assertTrue(await(() -> publisherThread() == null), "the publisher did not stop");

            assertEquals(0, producer.sends.get(), "the batch of the term that lost the leadership was delivered");
            assertEquals(0, store.saveAttempts.get(), "the offset was moved by a term that lost the leadership");
        } finally {
            publisher.stop(1L, false);
        }
    }

    /**
     * The thread of the publisher.
     *
     * @return the thread, {@code null} when it is gone already
     */
    private static Thread publisherThread() {
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            if ("cdc-publisher".equals(thread.getName())) {
                return thread;
            }
        }
        return null;
    }

    /**
     * A queue that holds the batch back until the test releases it.
     */
    private static class ReleasableQueue extends LinkedBlockingQueue<RecordBatch> {

        /**
         * Counts down when the publisher waits for a batch.
         */
        private final CountDownLatch entered = new CountDownLatch(1);

        /**
         * Counts down when the publisher got a batch.
         */
        private final CountDownLatch polled = new CountDownLatch(1);

        /**
         * Counts down when the test releases the publisher.
         */
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public RecordBatch poll(long timeout, TimeUnit unit) throws InterruptedException {
            entered.countDown();
            release.await();
            RecordBatch batch = super.poll();
            polled.countDown();
            return batch;
        }

        /**
         * Releases the publisher.
         */
        void release() {
            release.countDown();
        }
    }

    /**
     * A producer that only counts the messages.
     */
    private static class CountingProducer implements MqProducer {

        private final AtomicInteger sends = new AtomicInteger();

        @Override
        public void send(MqMessage message) {
            sends.incrementAndGet();
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    /**
     * An offset storage that can simulate a fenced write.
     */
    private static class FakeOffsetStore implements OffsetStore {

        private final AtomicInteger saveAttempts = new AtomicInteger();

        private volatile BinlogOffset saved;

        private volatile boolean fenced;

        @Override
        public BinlogOffset load() {
            return saved;
        }

        @Override
        public void save(BinlogOffset offset) {
            saveAttempts.incrementAndGet();
            if (fenced) {
                throw new OffsetFencedException("the leadership has been taken over");
            }
            saved = offset;
        }

        @Override
        public long beginTerm() {
            return 1L;
        }

        @Override
        public String type() {
            return "fake";
        }
    }
}
