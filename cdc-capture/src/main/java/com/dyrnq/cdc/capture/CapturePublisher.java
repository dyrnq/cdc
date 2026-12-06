package com.dyrnq.cdc.capture;

import java.util.LinkedHashSet;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.CdcRecord;
import com.dyrnq.cdc.model.Env;
import com.dyrnq.cdc.mq.JsonCodec;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.mq.MqProducer;
import com.dyrnq.cdc.spi.mq.UndeliverableMessageException;
import com.dyrnq.cdc.spi.offset.OffsetFencedException;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreResetException;

/**
 * Publisher thread: delivers the change batches from the queue to the MQ.
 *
 * <p><b>A failed delivery never loses data</b>: when the MQ is unstable the batch is retried with
 * backoff until it succeeds or the process exits. While retrying, the queue fills up, the binlog
 * thread blocks and backpressure reaches MySQL — the source binlog piles up server-side but is not lost.
 *
 * <p><b>The offset is only written to disk after the batch has been delivered successfully</b>:
 * send + flush first, then save the offset. The other way round (saving the offset before sending
 * the messages) would lose this batch for good on a crash.
 *
 * <p><b>A failure of the offset write does not deliver the batch again</b>: the messages are in
 * the MQ, so they are not sent a second time — only the write is retried. The two failures are
 * told apart in the log as well: a delivery that failed says so, a write that failed says that
 * too, and the operator does not go and look at the broker when the problem is the storage.
 *
 * <p><b>The offset never moves past a batch that was not delivered</b>: when a batch is given up
 * (a failed delivery during the shutdown) the drain stops there and the batches that are still
 * queued are not delivered either. They are replayed by the next leader from the offset that is
 * stored, so nothing is lost.
 *
 * <p><b>Fencing</b>: in HA mode the shared offset storage rejects the write of a leader that has
 * been replaced ({@link OffsetFencedException}). The publisher then stops immediately — it is no
 * longer the owner of the stream, delivering more messages would duplicate the data of the new
 * leader.
 *
 * <p><b>A storage that was reset stops the delivery too</b>: when the storage says that it has been
 * reset ({@link OffsetStoreResetException} — the record of the offset is gone and the record of the
 * token is still there), the capture does not know where it is any more: it writes no offset and
 * stops the delivery. The batch that was not delivered is replayed by the next leader, once the
 * operator has repaired the storage.
 *
 * <p><b>A message that will never be delivered stops the delivery too</b>: when the broker refuses
 * a record for good ({@link UndeliverableMessageException} — the record is bigger than the broker
 * accepts, the client is not allowed to write to the topic), a retry cannot succeed. The publisher
 * stops instead of retrying the batch for ever: the offset does not move past the batch, so
 * nothing is lost, and the operator is told which record it is about.
 */
public class CapturePublisher implements Runnable {

    private static final Logger LOG = Logger.getLogger(CapturePublisher.class.getName());

    /**
     * Polling interval while paused (milliseconds).
     */
    private static final long PAUSE_POLL_MS = 200L;

    /**
     * Initial backoff after a failed delivery (milliseconds).
     */
    private static final long RETRY_BASE_MS = 500L;

    /**
     * Maximum backoff after a failed delivery (milliseconds).
     */
    private static final long RETRY_MAX_MS = 10_000L;

    private final BlockingQueue<RecordBatch> queue;

    private final MqProducer producer;

    private final JsonCodec codec;

    private final Env env;

    private final OffsetStore offsetStore;

    private final AtomicBoolean running = new AtomicBoolean(false);

    private final AtomicBoolean paused = new AtomicBoolean(false);

    /**
     * Whether the batches that are still queued have to be delivered when the thread exits.
     *
     * <p>{@code false} in the HA mode when the leadership is lost: the new leader replays those
     * batches from the shared offset, delivering them here would duplicate them.
     */
    private volatile boolean drainOnStop = true;

    /**
     * Whether the leadership has been lost (the offset write was fenced).
     */
    private volatile boolean fenced;

    /**
     * Why the delivery stopped for good, empty while it delivers.
     *
     * <p>The reason is what the readiness of the capture answers: a capture whose publisher does
     * not deliver any more is not ready, and the reason says what happened (the offset write was
     * refused, the storage was reset, a message will never be delivered).
     */
    private volatile String stopReason = "";

    /**
     * Whether a batch was given up without being delivered, or without its offset being stored.
     *
     * <p>A batch that was polled from the queue and not delivered must not be followed by the
     * delivery of a later batch: the offset of the later batch would be persisted and the
     * undelivered batch could never be replayed. The same holds for a batch that was delivered
     * but whose offset could not be stored: the offset of a later batch must not move past it.
     * The drain is skipped when this is set — the batches that are still queued are replayed by
     * the next leader from the stored offset.
     */
    private volatile boolean undelivered;

    private final AtomicLong published = new AtomicLong();

    private final AtomicLong failures = new AtomicLong();

    /**
     * How often the progress is written to the log (milliseconds), {@code 0} switches it off.
     */
    private final long progressLogIntervalMs;

    /**
     * The moment the publisher was started (epoch millis).
     */
    private final long startedAt = System.currentTimeMillis();

    /**
     * The offset of the last delivered batch, for the log.
     */
    private volatile String lastOffsetDesc = "";

    /**
     * The moment of the last successful delivery (epoch millis).
     *
     * <p>It tells an idle capture from a stuck one: the operator sees that nothing was delivered
     * for a while, and the reason is in the counters (the queue, the failures).
     */
    private volatile long lastDeliveryAt = 0;

    /**
     * The moment the last progress line was written (epoch millis).
     */
    private volatile long lastProgressTs = System.currentTimeMillis();

    private volatile Throwable lastError;

    private volatile Thread thread;

    public CapturePublisher(BlockingQueue<RecordBatch> queue, MqProducer producer, Env env, OffsetStore offsetStore) {
        this(queue, producer, env, offsetStore, 0L);
    }

    public CapturePublisher(
            BlockingQueue<RecordBatch> queue,
            MqProducer producer,
            Env env,
            OffsetStore offsetStore,
            long progressLogIntervalMs) {
        this.queue = queue;
        this.producer = producer;
        this.codec = new JsonCodec();
        this.env = env;
        this.offsetStore = offsetStore;
        this.progressLogIntervalMs = progressLogIntervalMs;
    }

    /**
     * Starts the publisher thread.
     */
    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        Thread t = new Thread(this, "cdc-publisher");
        // A daemon thread: a publisher that is stuck in a broker that does not answer must not
        // keep the process alive (and its port bound) after the application has stopped. The
        // drain of the queue is done by the shutdown of the application, before it.
        t.setDaemon(true);
        this.thread = t;
        t.start();
        LOG.info("Publisher thread started: queueCapacity=" + (queue.size() + queue.remainingCapacity())
                + " progressLogIntervalMs=" + progressLogIntervalMs);
    }

    /**
     * Stops the publisher thread: drain and flush the queue first, then exit.
     *
     * @param drainTimeout how long to wait for the drain (milliseconds)
     * @param drain        whether the batches that are still queued have to be delivered
     */
    public void stop(long drainTimeout, boolean drain) {
        this.drainOnStop = drain;
        if (!running.compareAndSet(true, false)) {
            return;
        }
        Thread t = this.thread;
        if (t != null) {
            try {
                t.join(drainTimeout);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        this.thread = null;
        LOG.info("Publisher thread stopped: published=" + published.get()
                + " failures=" + failures.get()
                + " queued=" + queue.size()
                + " lastOffset=" + (lastOffsetDesc.isEmpty() ? "-" : lastOffsetDesc)
                + " uptime=" + ((System.currentTimeMillis() - startedAt) / 1000L) + "s");
    }

    @Override
    public void run() {
        while (running.get()) {
            logProgress();
            if (paused.get()) {
                // Paused: stop consuming the queue. Once the queue fills up the binlog thread
                // blocks — that is exactly what "paused" means: nothing is sent downstream, but
                // nothing is lost either, the source binlog piles up server-side.
                sleepQuietly(PAUSE_POLL_MS);
                continue;
            }
            RecordBatch batch;
            try {
                batch = queue.poll(PAUSE_POLL_MS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (batch == null) {
                continue;
            }
            if (!running.get() && !drainOnStop) {
                // The leadership was lost while the batch was waiting in the queue: the new
                // leader replays it from the shared offset, delivering it here would deliver it
                // twice.
                LOG.warning("the leadership was lost, " + batch.size()
                        + " records are not delivered (the new leader replays them)");
                continue;
            }
            publishWithRetry(batch);
        }
        // Send the batches left in the queue before exiting (a shutdown never loses data)
        if (drainOnStop && !fenced && !undelivered) {
            drain();
        } else if (undelivered) {
            // A batch was given up before it was delivered, or its offset could not be stored:
            // the offset stays behind it, so the batches that are still queued are replayed by the
            // next leader.
            LOG.warning("the batches that are still queued are not delivered: a batch was given up"
                    + " before it was delivered, or its offset could not be stored (they are replayed"
                    + " after a restart)");
        }
    }

    private void publishWithRetry(RecordBatch batch) {
        long backoff = RETRY_BASE_MS;
        int attempt = 0;
        // Always try at least once: even while the process is exiting this batch must be sent first
        boolean first = true;
        while (first || running.get()) {
            first = false;
            attempt++;
            try {
                for (CdcRecord record : batch.records()) {
                    MqMessage message = codec.encode(record, env);
                    producer.send(message);
                }
                producer.flush();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                // The batch was not delivered: the offset must not move past it
                this.undelivered = true;
                return;
            } catch (UndeliverableMessageException e) {
                // The broker refused this record for good (it is too big, the client is not
                // allowed to write to the topic): a retry cannot succeed, so the batch would
                // be sent for ever. The delivery stops here instead: the offset does not move
                // past the batch, so nothing is lost - the batch is replayed once the problem
                // has been repaired.
                failures.incrementAndGet();
                lastError = e;
                this.undelivered = true;
                this.stopReason =
                        "a message will never be delivered, the publisher does not deliver any more: " + e.getMessage();
                running.set(false);
                LOG.log(Level.SEVERE, "The delivery stops: a message will never be delivered: " + e.getMessage(), e);
                return;
            } catch (Exception e) {
                failures.incrementAndGet();
                lastError = e;
                String message = "Failed to deliver to the MQ (attempt #" + attempt + "), retrying in " + backoff
                        + "ms: records=" + batch.size() + " topics=" + topicsOf(batch) + ": " + e.getMessage();
                if (attempt == 1) {
                    // The first failure carries the stack trace: the message of the exception
                    // (a timeout, a connection refused) rarely says which call failed. The
                    // retries only carry the message, one stack trace per second would drown
                    // the log.
                    LOG.log(Level.WARNING, message, e);
                } else {
                    LOG.log(Level.WARNING, message);
                }
                // The loop of the publisher is blocked here, so the progress line is written from
                // here: it is the heartbeat that tells the operator that the capture is alive but
                // stuck (the queue grows, the failures are counted).
                logProgress();
                sleepQuietly(backoff);
                backoff = Math.min(backoff * 2, RETRY_MAX_MS);
                continue;
            }
            // The batch is delivered: the messages are in the MQ. The offset is written now, and
            // a failure of the write is not a failure of the delivery: the batch is not delivered
            // again (the messages are already there), only the write is retried.
            published.addAndGet(batch.size());
            lastError = null;
            this.lastDeliveryAt = System.currentTimeMillis();
            if (batch.resumeOffset() != null) {
                this.lastOffsetDesc = batch.resumeOffset().getFile() + ":"
                        + batch.resumeOffset().getPosition();
            }
            saveTheOffset(batch);
            return;
        }
        // The process exited before this batch could be sent: the offset was not advanced, so after
        // a restart it is replayed from the previous offset and no data is lost. The batches that
        // are still queued must not be delivered either: their offset is behind this one, and
        // saving it would skip this batch for good.
        this.undelivered = true;
        LOG.warning("Process exited with " + batch.size()
                + " records not delivered (they will be replayed after a restart)");
    }

    /**
     * Writes the offset of a batch that has been delivered.
     *
     * <p><b>A failure of the write is not a failure of the delivery.</b> The messages are in the
     * MQ, so the batch is not delivered again: only the write is retried. The batch that waits in
     * the queue is not delivered either, because the offset of a later batch must not move past a
     * batch whose offset is not stored.
     *
     * @param batch the batch that has been delivered
     */
    private void saveTheOffset(RecordBatch batch) {
        if (offsetStore == null) {
            return;
        }
        long backoff = RETRY_BASE_MS;
        int attempt = 0;
        // Always try at least once: the offset of a delivered batch is written even when the
        // process is exiting
        boolean first = true;
        while (first || running.get()) {
            first = false;
            attempt++;
            try {
                offsetStore.save(batch.resumeOffset());
                return;
            } catch (OffsetFencedException e) {
                // The leadership has been taken over: this process must not deliver anything
                // anymore, the new leader owns the stream from now on.
                this.fenced = true;
                this.lastError = e;
                this.stopReason =
                        "the offset write was refused, the publisher does not deliver any more: " + e.getMessage();
                failures.incrementAndGet();
                LOG.log(Level.SEVERE, "The leadership was lost, the delivery stops: " + e.getMessage(), e);
                running.set(false);
                return;
            } catch (OffsetStoreResetException e) {
                // The offset storage has been reset: the capture does not know where it is any
                // more, so it must not write an offset. The delivery stops here: the batch that
                // is not delivered is replayed by the next leader, once the storage is repaired.
                this.fenced = true;
                this.lastError = e;
                this.stopReason =
                        "the offset storage was reset, the publisher does not deliver any more: " + e.getMessage();
                failures.incrementAndGet();
                LOG.log(Level.SEVERE, "The offset storage was reset, the delivery stops: " + e.getMessage(), e);
                running.set(false);
                return;
            } catch (Exception e) {
                failures.incrementAndGet();
                lastError = e;
                String message = "Failed to save the offset (attempt #" + attempt + "), retrying in " + backoff
                        + "ms: the batch is delivered, it is not delivered again: " + e.getMessage();
                if (attempt == 1) {
                    LOG.log(Level.WARNING, message, e);
                } else {
                    LOG.log(Level.WARNING, message);
                }
                logProgress();
                sleepQuietly(backoff);
                backoff = Math.min(backoff * 2, RETRY_MAX_MS);
            }
        }
        // The process exited before the offset could be written: the offset stays behind this
        // batch, so the batch is replayed after a restart (it is delivered twice, which is the
        // price of a delivery that cannot be recorded).
        this.undelivered = true;
        LOG.warning("Process exited with " + batch.size()
                + " records delivered but not stored (they will be replayed after a restart)");
    }

    /**
     * The topics of a batch, for the log of a failure.
     *
     * <p>A batch usually holds the records of one transaction, so it has one topic; a batch
     * that spans several topics (a transaction that touches several tables) has several.
     *
     * @param batch the batch
     * @return the topics, comma separated
     */
    private String topicsOf(RecordBatch batch) {
        LinkedHashSet<String> topics = new LinkedHashSet<>();
        for (CdcRecord record : batch.records()) {
            topics.add(codec.topicOf(record, env));
        }
        return topics.isEmpty() ? "-" : String.join(",", topics);
    }

    private void drain() {
        RecordBatch batch;
        while ((batch = queue.poll()) != null) {
            try {
                for (CdcRecord record : batch.records()) {
                    producer.send(codec.encode(record, env));
                }
                producer.flush();
            } catch (Exception e) {
                // The drain stops here: this batch was not delivered, so the offset must not move
                // past it. Delivering the batches that are still queued would save their offset
                // and this batch could never be replayed — the data would be lost for good.
                this.undelivered = true;
                failures.incrementAndGet();
                LOG.log(
                        Level.WARNING,
                        "Failed to deliver while draining the queue during shutdown: " + e.getMessage()
                                + " (the drain stops here: the offset stays behind this batch, it is replayed"
                                + " after a restart)",
                        e);
                return;
            }
            // The batch is delivered: the offset is written now. A failure of the write is not a
            // failure of the delivery, but the drain stops all the same: the offset of a later
            // batch must not move past a batch whose offset is not stored.
            published.addAndGet(batch.size());
            this.lastDeliveryAt = System.currentTimeMillis();
            if (batch.resumeOffset() != null) {
                this.lastOffsetDesc = batch.resumeOffset().getFile() + ":"
                        + batch.resumeOffset().getPosition();
            }
            if (offsetStore != null) {
                try {
                    offsetStore.save(batch.resumeOffset());
                } catch (OffsetFencedException e) {
                    this.fenced = true;
                    this.stopReason =
                            "the offset write was refused, the publisher does not deliver any more: " + e.getMessage();
                    LOG.log(Level.SEVERE, "The leadership was lost while draining the queue: " + e.getMessage(), e);
                    return;
                } catch (OffsetStoreResetException e) {
                    this.fenced = true;
                    this.stopReason =
                            "the offset storage was reset, the publisher does not deliver any more: " + e.getMessage();
                    LOG.log(
                            Level.SEVERE,
                            "The offset storage was reset while draining the queue: " + e.getMessage(),
                            e);
                    return;
                } catch (Exception e) {
                    // The batch is delivered, but its offset is not stored: the offset stays behind
                    // it and the batch is replayed after a restart. The drain stops here: the
                    // offset of a later batch must not move past a batch whose offset is not
                    // stored.
                    this.undelivered = true;
                    failures.incrementAndGet();
                    LOG.log(
                            Level.WARNING,
                            "Failed to save the offset while draining the queue during shutdown: " + e.getMessage()
                                    + " (the batch is delivered, the offset stays behind it: it is replayed after a"
                                    + " restart)",
                            e);
                    return;
                }
            }
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Writes the progress of the publisher to the log.
     *
     * <p>The size of the queue is the interesting number: it is the distance between the binlog
     * thread and the MQ. A queue that grows means that the MQ is slower than the source; a queue
     * that stays empty means that the capture is waiting for the source.
     */
    private void logProgress() {
        if (progressLogIntervalMs <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastProgressTs < progressLogIntervalMs) {
            return;
        }
        lastProgressTs = now;
        LOG.info("publisher progress: published=" + published.get()
                + " failures=" + failures.get()
                + " queued=" + queue.size() + "/" + (queue.size() + queue.remainingCapacity())
                + " lastOffset=" + (lastOffsetDesc.isEmpty() ? "-" : lastOffsetDesc)
                + " uptime=" + ((now - startedAt) / 1000L) + "s");
    }

    /**
     * Pauses delivery (no data is lost, it is just not sent downstream).
     */
    public void pause() {
        paused.set(true);
    }

    /**
     * Resumes delivery.
     */
    public void resume() {
        paused.set(false);
    }

    /**
     * @return whether delivery is paused
     */
    public boolean isPaused() {
        return paused.get();
    }

    /**
     * @return whether the publisher is still delivering
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * @return the number of records delivered successfully
     */
    public long publishedCount() {
        return published.get();
    }

    /**
     * @return the number of delivery failures
     */
    public long failureCount() {
        return failures.get();
    }

    /**
     * @return the most recent delivery exception
     */
    public Throwable lastError() {
        return lastError;
    }

    /**
     * Whether the offset write was fenced, i.e. the leadership has been taken over by another
     * process.
     *
     * @return whether the publisher has been fenced
     */
    public boolean isFenced() {
        return fenced;
    }

    /**
     * Why the delivery stopped for good, empty while the publisher delivers.
     *
     * <p>It is what the readiness of the capture answers: the capture is not ready when its
     * publisher does not deliver any more, and the reason says what happened.
     *
     * @return the reason, an empty string while the publisher delivers
     */
    public String stopReason() {
        return stopReason;
    }

    /**
     * The offset of the last delivered batch.
     *
     * @return the offset, or {@code null} when nothing was delivered yet
     */
    public String lastOffset() {
        String offset = this.lastOffsetDesc;
        return offset == null || offset.isEmpty() ? null : offset;
    }

    /**
     * The moment of the last successful delivery (epoch millis).
     *
     * @return the moment, or 0 when nothing was delivered yet
     */
    public long lastDeliveryAt() {
        return lastDeliveryAt;
    }
}
