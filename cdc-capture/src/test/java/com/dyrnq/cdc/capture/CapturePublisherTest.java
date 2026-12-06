package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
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
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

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
        return batch(200L, "A001");
    }

    /**
     * A batch that resumes at the given position.
     *
     * @param position the position of the resume offset
     * @param orderNo  the value of the order_no column (it tells the batches apart)
     * @return the batch
     */
    private static RecordBatch batch(long position, String orderNo) {
        CdcRecord record = new CdcRecord("demo", "t_order", OpType.INSERT);
        record.getRow().put("id", 1L);
        record.getRow().put("order_no", orderNo);
        record.setOffset(new BinlogOffset("mysql-bin.000001", 100L));
        return new RecordBatch(List.of(record), new BinlogOffset("mysql-bin.000001", position));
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
    @DisplayName("a storage that was reset stops the delivery immediately")
    void aResetStorageStopsThePublisher() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CountingProducer producer = new CountingProducer();
        FakeOffsetStore store = new FakeOffsetStore();
        store.reset = true;

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(publisher::isFenced), "the publisher was not stopped by the reset of the storage");

            // The capture does not know where it is any more: it writes no offset and it does not
            // deliver any more. The batch is replayed by the next leader, once the storage is
            // repaired.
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

    @Test
    @DisplayName("a failure of the offset write does not deliver the batch again")
    void aFailedOffsetWriteDoesNotDeliverTheBatchAgain() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CountingProducer producer = new CountingProducer();
        // the storage fails the first two writes, then it works
        FailingOffsetStore store = new FailingOffsetStore(2);

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> store.saved != null), "the offset was not saved");

            // The messages are in the MQ: the failure of the write must not deliver them again.
            assertEquals(1, producer.sends.get(), "the batch was delivered more than once");
            assertEquals(3, store.saveAttempts.get(), "the write was not retried");
            assertEquals(1, publisher.publishedCount(), "the records were counted more than once");
        } finally {
            publisher.stop(2_000L, true);
        }
    }

    @Test
    @DisplayName("a failure of the offset write is not reported as a failure of the delivery")
    void aFailedOffsetWriteIsNotReportedAsAFailureOfTheDelivery() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        CountingProducer producer = new CountingProducer();
        FailingOffsetStore store = new FailingOffsetStore(1);

        LogRecorder recorder = new LogRecorder();
        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> store.saved != null), "the offset was not saved");

            String log = recorder.text();
            assertTrue(log.contains("Failed to save the offset"), "the failure of the write is not told: " + log);
            assertFalse(
                    log.contains("Failed to deliver to the MQ"),
                    "the failure is told as a failure of the delivery: " + log);
        } finally {
            publisher.stop(2_000L, true);
            recorder.close();
        }
    }

    @Test
    @DisplayName("a failure of the delivery delivers the batch again")
    void aFailedDeliveryDeliversTheBatchAgain() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        // the producer fails the first two flushes, then it works
        FailingProducer producer = new FailingProducer(2);
        FakeOffsetStore store = new FakeOffsetStore();

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> store.saved != null), "the offset was not saved");

            // The batch was not delivered: it is sent again, and the offset is written once, when
            // the delivery finally succeeds.
            assertEquals(3, producer.sends.get(), "the batch was not delivered again");
            assertEquals(1, store.saveAttempts.get(), "the offset was written more than once");
            assertEquals(1, publisher.publishedCount(), "the records were counted more than once");
        } finally {
            publisher.stop(2_000L, true);
        }
    }

    @Test
    @DisplayName("a message that will never be delivered stops the delivery")
    void aMessageThatWillNeverBeDeliveredStopsTheDelivery() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        UndeliverableProducer producer = new UndeliverableProducer();
        FakeOffsetStore store = new FakeOffsetStore();

        LogRecorder recorder = new LogRecorder();
        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            queue.put(batch());
            assertTrue(await(() -> !publisher.isRunning()), "the publisher did not stop");

            // The broker refused the record for good: a retry cannot succeed, so the batch is
            // not sent again and the offset does not move past it (nothing is lost, the batch
            // is replayed once the problem is repaired).
            assertEquals(1, producer.sends.get(), "the batch was delivered again");
            assertEquals(0, store.saveAttempts.get(), "the offset moved past a batch that was not delivered");
            assertNull(store.saved, "the offset of a batch that was not delivered was stored");
            assertTrue(
                    publisher.stopReason().contains("never be delivered"),
                    "the reason does not say what is wrong: " + publisher.stopReason());
            assertNotNull(publisher.lastError(), "the failure is not remembered");
            assertTrue(
                    String.valueOf(publisher.lastError().getMessage()).contains("too big"),
                    "the failure does not say what is wrong: "
                            + publisher.lastError().getMessage());
            String log = recorder.text();
            assertTrue(log.contains("will never be delivered"), "the log does not say what is wrong: " + log);
        } finally {
            publisher.stop(2_000L, false);
            recorder.close();
        }
    }

    @Test
    @DisplayName("the drain stops at the first failure: the offset of the next batch is not saved")
    void theDrainStopsAtTheFirstFailure() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        ContentFailingProducer producer = new ContentFailingProducer("A001");
        FakeOffsetStore store = new FakeOffsetStore();

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        // the publisher does not consume the queue: the batches wait for the drain of the
        // shutdown
        publisher.pause();
        publisher.start();
        try {
            queue.put(batch(100L, "A001"));
            queue.put(batch(200L, "A002"));

            // the shutdown drains the queue: the delivery of the first batch fails
            publisher.stop(2_000L, true);

            assertEquals(1, producer.flushes.get(), "the drain did not try to deliver the first batch");
            assertTrue(
                    producer.sentValues.stream().noneMatch(v -> v.contains("A002")),
                    "a batch was delivered although the batch before it had failed");
            assertEquals(0, store.saveAttempts.get(), "the offset moved past the batch that failed");
            assertNull(store.saved, "the offset of a batch that was not delivered was stored");
        } finally {
            publisher.stop(2_000L, true);
        }
    }

    @Test
    @DisplayName("the shutdown that interrupts the retries does not deliver the queued batches")
    void theShutdownThatInterruptsTheRetriesDoesNotDeliverTheQueuedBatches() throws InterruptedException {
        BlockingQueue<RecordBatch> queue = new ArrayBlockingQueue<>(8);
        ContentFailingProducer producer = new ContentFailingProducer("A001");
        FakeOffsetStore store = new FakeOffsetStore();

        CapturePublisher publisher = new CapturePublisher(queue, producer, Env.PROD, store);
        publisher.start();
        try {
            // the first batch is delivered and fails: the publisher retries it
            queue.put(batch(100L, "A001"));
            assertTrue(await(() -> producer.flushes.get() >= 1), "the publisher did not try to deliver the batch");

            // a second batch waits in the queue
            queue.put(batch(200L, "A002"));

            // the shutdown interrupts the retries of the first batch
            publisher.stop(2_000L, true);
            assertTrue(await(() -> publisherThread() == null), "the publisher did not stop");

            // the first batch was not delivered: the offset must not move past it, so the second
            // batch must not be delivered either (it is replayed by the next leader)
            assertTrue(
                    producer.sentValues.stream().noneMatch(v -> v.contains("A002")),
                    "a batch was delivered although the batch before it had not been delivered");
            assertEquals(0, store.saveAttempts.get(), "the offset moved past the batch that was not delivered");
            assertNull(store.saved, "the offset of a batch that was not delivered was stored");
        } finally {
            publisher.stop(2_000L, true);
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
     * A producer whose delivery fails for the records of one batch (the order_no of the record).
     *
     * <p>The failure is decided by the content of the message, so the test does not depend on the
     * number of retries: the batch that fails always fails, the other one always succeeds.
     */
    private static class ContentFailingProducer implements MqProducer {

        private final String failingOrderNo;

        private final AtomicInteger sends = new AtomicInteger();

        private final AtomicInteger flushes = new AtomicInteger();

        private final List<String> sentValues = Collections.synchronizedList(new ArrayList<>());

        private volatile String lastValue = "";

        ContentFailingProducer(String failingOrderNo) {
            this.failingOrderNo = failingOrderNo;
        }

        @Override
        public void send(MqMessage message) {
            sends.incrementAndGet();
            lastValue = new String(message.getValue(), StandardCharsets.UTF_8);
            sentValues.add(lastValue);
        }

        @Override
        public void flush() {
            flushes.incrementAndGet();
            if (lastValue.contains(failingOrderNo)) {
                throw new IllegalStateException("simulated failure of the batch " + failingOrderNo);
            }
        }

        @Override
        public void close() {}
    }

    /**
     * A producer whose record will never be delivered: the broker refuses it for good (it is
     * too big, the client is not allowed to write to the topic).
     */
    private static class UndeliverableProducer implements MqProducer {

        private final AtomicInteger sends = new AtomicInteger();

        private volatile MqMessage last;

        @Override
        public void send(MqMessage message) {
            sends.incrementAndGet();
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
     * An offset storage that can simulate a fenced write.
     */
    private static class FakeOffsetStore implements OffsetStore {

        private final AtomicInteger saveAttempts = new AtomicInteger();

        private volatile BinlogOffset saved;

        private volatile boolean fenced;

        private volatile boolean reset;

        @Override
        public BinlogOffset load() {
            return saved;
        }

        @Override
        public void save(BinlogOffset offset) {
            saveAttempts.incrementAndGet();
            if (reset) {
                throw new OffsetStoreResetException("the storage has been reset");
            }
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

    /**
     * An offset storage whose write fails a few times before it works.
     *
     * <p>It stands for a storage that cannot be reached for a moment (a full disk, a hiccup of
     * the database).
     */
    private static class FailingOffsetStore implements OffsetStore {

        private final AtomicInteger failuresLeft;

        private final AtomicInteger saveAttempts = new AtomicInteger();

        private volatile BinlogOffset saved;

        FailingOffsetStore(int failures) {
            this.failuresLeft = new AtomicInteger(failures);
        }

        @Override
        public BinlogOffset load() {
            return saved;
        }

        @Override
        public void save(BinlogOffset offset) {
            saveAttempts.incrementAndGet();
            if (failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("failed to save the offset");
            }
            saved = offset;
        }

        @Override
        public long beginTerm() {
            return 1L;
        }

        @Override
        public String type() {
            return "failing";
        }
    }

    /**
     * A producer whose delivery fails a few times before it works.
     */
    private static class FailingProducer implements MqProducer {

        private final AtomicInteger failuresLeft;

        private final AtomicInteger sends = new AtomicInteger();

        FailingProducer(int failures) {
            this.failuresLeft = new AtomicInteger(failures);
        }

        @Override
        public void send(MqMessage message) {
            sends.incrementAndGet();
        }

        @Override
        public void flush() {
            if (failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("simulated failure of the delivery");
            }
        }

        @Override
        public void close() {}
    }

    /**
     * Records the lines that the publisher writes to the log.
     */
    private static class LogRecorder extends java.util.logging.Handler {

        private final java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(CapturePublisher.class.getName());

        private final java.util.List<String> lines = Collections.synchronizedList(new ArrayList<>());

        LogRecorder() {
            logger.addHandler(this);
        }

        @Override
        public void publish(java.util.logging.LogRecord record) {
            lines.add(String.valueOf(record.getMessage()));
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }

        /**
         * @return the lines that were written
         */
        String text() {
            return String.join("\n", lines);
        }
    }
}
