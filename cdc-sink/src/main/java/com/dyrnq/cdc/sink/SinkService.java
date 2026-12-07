package com.dyrnq.cdc.sink;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.noear.solon.Solon;
import org.noear.solon.annotation.Component;
import org.noear.solon.annotation.Inject;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.Props;
import org.noear.solon.core.bean.LifecycleBean;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.log.CdcLog;
import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqFactory;
import com.dyrnq.cdc.spi.mq.MqMessage;
import com.dyrnq.cdc.spi.sink.NonRetryableException;
import com.dyrnq.cdc.spi.sink.SinkFactory;
import com.dyrnq.cdc.spi.sink.SinkRecord;
import com.dyrnq.cdc.spi.sink.SinkWriter;

/**
 * Main service of the sink side: consume from MQ and land.
 *
 * <p>The landing itself is an implementation of the Java SPI ({@link SinkWriter}): the built-in
 * one only writes the changes to the log, the others (Elasticsearch, a JDBC database, ...) are
 * add-on jars in the {@code lib/} directory of the sink.
 *
 * <p>The semantics are <b>at-least-once</b>:
 * <ol>
 *     <li>Poll a batch of messages;</li>
 *     <li>land the whole batch (on failure retry in place, no offset is committed while retrying);</li>
 *     <li>commit the consumer offset only after the whole batch has been landed successfully.</li>
 * </ol>
 * If the process crashes in the window between "landed but not yet committed", the batch is replayed after a restart ——
 * to achieve exactly-once, the landing side should do an idempotent upsert by primary key.
 *
 * <p><b>A change that cannot be landed</b>: a landing that fails for good (a value that is too
 * long, a constraint that is broken) is told apart from a failure that is transient (the
 * destination is down) by the implementation itself. The policy of the landing
 * ({@code cdc.sink.landing-policy}) decides what happens to it: the batch waits for an operator
 * ({@code block}, the default, nothing is lost) or the change goes to the dead letter and the
 * rest of the batch is landed ({@code skip}).
 *
 * <p><b>Horizontal concurrency</b>: multiple sink replicas share the same consumer group and run in parallel over the topic partitions.
 * The partition count determines the concurrency limit (how many {@code topic-partitions} the capture side is configured with is the maximum concurrency).
 *
 * <p>The consumption does not start with the application: {@link #startConsuming()} is called when the
 * application is up, that is when the server of the application is bound. An application that cannot
 * bind its port must not take a single message.
 */
@Component
public class SinkService implements LifecycleBean {

    private static final Logger LOG = Logger.getLogger(SinkService.class.getName());

    /**
     * Time to wait for the consume thread to exit on shutdown (milliseconds).
     */
    private static final long STOP_TIMEOUT_MS = 10_000L;

    /**
     * Interval for refreshing the subscription: the topics that appeared while the sink runs are
     * picked up (milliseconds).
     */
    private static final long REFRESH_INTERVAL_MS = 10_000L;

    /**
     * Interval for the maintenance of the subscription: the messages that a consumer that died
     * left behind are handed over to the other consumers (milliseconds).
     */
    private static final long MAINTAIN_INTERVAL_MS = 10_000L;

    /**
     * Interval for the warning about the empty subscription (milliseconds): the sink that
     * receives nothing says it, so that it does not look alive.
     */
    private static final long NO_TOPIC_INTERVAL_MS = 60_000L;

    /**
     * The namespace of the options of the message queue.
     */
    private static final String MQ_OPTIONS = "cdc.sink.mq.options";

    /**
     * The namespace of the options of the landing.
     */
    private static final String SINK_OPTIONS = "cdc.sink.sink.options";

    /**
     * Maximum granularity of a single sleep, so that shutdown is responded to promptly.
     */
    private static final long SLEEP_SLICE_MS = 100L;

    @Inject
    private SinkConfig config;

    /**
     * The raw configuration; the options of the SPI implementations are read from it.
     */
    private volatile Props props;

    private final AtomicBoolean running = new AtomicBoolean();

    private final AtomicBoolean paused = new AtomicBoolean();

    /**
     * The landing is up: the sink lands the messages it polls.
     *
     * <p>It is false while the destination cannot be reached: the sink waits for it and consumes
     * nothing (see {@link #createLanding()}).
     */
    private final AtomicBoolean landingReady = new AtomicBoolean();

    private final AtomicLong polled = new AtomicLong();

    private final AtomicLong handled = new AtomicLong();

    private final AtomicLong failures = new AtomicLong();

    /**
     * The number of the batches that could not be decoded.
     */
    private final AtomicLong decodeFailures = new AtomicLong();

    /**
     * The number of the changes that could not be landed and that were skipped.
     */
    private final AtomicLong skipped = new AtomicLong();

    private final AtomicLong commits = new AtomicLong();

    /**
     * The number of the batches that were landed successfully.
     */
    private final AtomicLong batches = new AtomicLong();

    /**
     * The moment the sink was started (epoch millis): the age of the process is in the progress
     * line.
     */
    private final long startedAt = System.currentTimeMillis();

    /**
     * The decoder of the messages; it is created when the sink starts, because it needs the
     * configuration.
     */
    private volatile MessageDecoder decoder;

    /**
     * The dead letter of the messages that cannot be decoded and of the changes that cannot be
     * landed; it is shared with the decoder, so that the files of the two do not collide.
     */
    private volatile DeadLetter deadLetter;

    /**
     * The policy of the changes that cannot be landed: {@code block} or {@code skip}.
     */
    private volatile String landingPolicy = "block";

    private volatile MqConsumer consumer;

    private volatile SinkWriter writer;

    private volatile Thread worker;

    private volatile String lastError = "";

    /**
     * The reason the landing did not come up, empty when it is up.
     */
    private volatile String landingError = "";

    /**
     * The moment of the last successful landing (epoch millis).
     *
     * <p>It tells a sink that has nothing to land from a sink that is stuck: the operator sees
     * that nothing landed for a while, and the reason is in the counters (the failures) and in
     * the landing error.
     */
    private volatile long lastLandedAt = 0;

    private volatile String lastSummary = "";

    /**
     * The description of the last batch that could not be decoded, so that the same failure is
     * not logged with its stack trace again and again.
     */
    private volatile String lastDecodeError = "";

    /**
     * The description of the last change that could not be landed.
     */
    private volatile String lastSkipped = "";

    /**
     * The summary of the last landed change, <b>without</b> the marker of the log landing: the
     * progress line must not look like a line of the log landing, or the parser of the
     * end-to-end test would read it as a change.
     */
    private volatile String lastLanded = "";

    /**
     * The topic of the last batch that was polled.
     */
    private volatile String lastTopic = "";

    private volatile long lastRescanTs;

    /**
     * The moment of the last maintenance of the subscription (epoch millis).
     */
    private volatile long lastMaintainTs;

    /**
     * The moment the last progress line was written (epoch millis).
     */
    private volatile long lastProgressTs = System.currentTimeMillis();

    /**
     * The moment the last warning about the empty subscription was written (epoch millis).
     */
    private volatile long lastNoTopicTs = System.currentTimeMillis();

    /**
     * Solon hands the context over before {@link #start()} is called; the raw configuration is
     * needed to read the free form options of the SPI implementations.
     *
     * @param ctx the context of the application
     */
    @Override
    public void setAppContext(AppContext ctx) {
        this.props = ctx == null ? null : ctx.cfg();
    }

    /**
     * The sink consumes nothing when the application starts.
     *
     * <p>The consumption starts when {@link #startConsuming()} is called, that is when the server of
     * the application is up. The order matters: a connection to the queue takes a port of the machine
     * for its source (the kernel gives the ports of the connections to the processes that make them),
     * and the port that the server wants could be one of them. A sink that cannot bind its port dies,
     * and the messages that it had taken would be lost with it.
     */
    @Override
    public void start() {
        // The consumption starts when the application is started: see SinkApp.
    }

    /**
     * Starts the consumption: the consumer is created, the topics are subscribed and the worker that
     * lands the messages is started.
     *
     * <p>The landing is created by the worker, not here: the destination is not always there when
     * the sink starts (the database is restarting, the network is not ready yet), and the worker
     * waits for it instead of the process dying (see {@link #createLanding()}).
     *
     * <p>The options of the landing are checked here, on the thread that starts the sink: an
     * option that is missing or wrong is a wrong configuration, not a transient failure, and the
     * process has to stop and say what is wrong.
     *
     * <p>The method is called once, when the application is up. Calling it again does nothing.
     */
    public synchronized void startConsuming() {
        if (this.consumer != null) {
            return;
        }
        // The type of the landing and its options are checked here, and not in the worker that
        // creates it: a wrong configuration is a wrong configuration, not a transient failure,
        // and the process has to stop and say what is wrong (a worker that dies would leave a
        // sink that consumes nothing behind).
        SinkFactory.validate(config.sink.type, config.toSinkContext(sinkOptions(), this::reportSkipped));
        this.consumer =
                MqFactory.createConsumer(config.mq.type, config.toMqContext(mqOptions()), SinkConfig.Mq.TYPE_KEY);
        this.deadLetter = new DeadLetter(config.deadLetterDir);
        this.decoder = new MessageDecoder(config, deadLetter);
        this.landingPolicy = normalizeLandingPolicy(config.landingPolicy);

        List<String> topics = config.mq.topics;
        try {
            if (topics != null && !topics.isEmpty()) {
                consumer.subscribe(topics);
            } else {
                // Kafka supports regex subscription on the broker side, so new topics are picked up automatically;
                // the Redis Streams implementation resolves the topics from the registry of the topics at startup
                // and relies on the periodic refresh below to keep up with new topics; RocketMQ resolves the topics
                // from the name server, the refresh below picks up the ones that were created in the meantime.
                consumer.subscribeByPattern(config.mq.topicPattern);
            }
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Failed to subscribe to topics", e);
            throw new IllegalStateException("Failed to subscribe to topics: " + e.getMessage(), e);
        }

        this.running.set(true);
        String name = "cdc-sink-"
                + (config.instanceId == null || config.instanceId.isBlank()
                        ? String.valueOf(ProcessHandle.current().pid())
                        : config.instanceId);
        Thread t = new Thread(this::loop, name);
        t.setDaemon(false);
        this.worker = t;
        t.start();

        LOG.info("sink started: mq=" + config.mq.type
                + " group=" + config.mq.groupId
                + " env=" + config.mq.env
                + " sink=" + config.sink.type
                + " poisonPolicy=" + decoder.policy()
                + " landingPolicy=" + landingPolicy
                + " deadLetter=" + (decoder.deadLetterEnabled() ? config.deadLetterDir : "off")
                + " instance=" + name
                + " pollTimeoutMs=" + config.pollTimeoutMs
                + " retryBackoffMs=" + config.retryBackoffMs
                + " progressLogIntervalMs=" + config.progressLogIntervalMs
                + " subscribed="
                + (topics == null || topics.isEmpty()
                        ? "pattern:" + config.mq.topicPattern
                        : String.join(",", topics)));
    }

    @Override
    public void stop() {
        // The JDK closes the handlers of the log when the JVM shuts down, and it does it in
        // parallel with this method: the handler is put back, otherwise the lines below would be
        // dropped without any error.
        CdcLog.ensureConsoleHandler();
        LOG.info("sink is shutting down ...");
        this.running.set(false);
        Thread t = this.worker;
        if (t != null) {
            t.interrupt();
            try {
                t.join(STOP_TIMEOUT_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        MqConsumer c = this.consumer;
        if (c != null) {
            try {
                c.close();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "Failed to close consumer", e);
            }
        }
        SinkWriter w = this.writer;
        if (w != null) {
            try {
                w.flush();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "Failed to flush the sink", e);
            }
            try {
                w.close();
            } catch (Exception e) {
                LOG.log(Level.WARNING, "Failed to close the sink", e);
            }
        }
        LOG.info("sink stopped: polled=" + polled.get()
                + " handled=" + handled.get()
                + " batches=" + batches.get()
                + " commits=" + commits.get()
                + " failures=" + failures.get()
                + " poisoned=" + (decoder == null ? 0 : decoder.poisoned())
                + " skipped=" + skipped.get()
                + " uptime=" + ((System.currentTimeMillis() - startedAt) / 1000L) + "s");
    }

    /**
     * Creates the landing and waits for it to come up.
     *
     * <p>The destination is not always there when the sink starts: the database is restarting, the
     * network is not ready yet, the connection times out. The sink does not die for that — it
     * retries the landing with a backoff and consumes nothing while the destination cannot be
     * reached (the offset is committed only after a successful landing, so nothing is lost and
     * nothing is taken from the queue that cannot be landed).
     *
     * <p>A <b>wrong configuration</b> is not a transient failure: an unknown type of landing or a
     * wrong option is not retried, the sink stops and says what is wrong.
     *
     * @return whether the landing came up; {@code false} when the sink is stopping
     */
    private boolean createLanding() {
        int attempt = 0;
        while (running.get()) {
            attempt++;
            try {
                SinkWriter w = SinkFactory.createWriter(
                        config.sink.type, config.toSinkContext(sinkOptions(), this::reportSkipped));
                this.writer = w;
                this.landingReady.set(true);
                this.landingError = "";
                LOG.info("the landing '" + config.sink.type + "' is up");
                return true;
            } catch (IllegalArgumentException e) {
                // The configuration of the landing is wrong: it is not a transient failure and
                // retrying would only repeat the same failure. The sink stops and says what is
                // wrong, instead of the worker dying silently and leaving a sink that consumes
                // nothing behind (a process that looks healthy but does nothing).
                this.landingError = String.valueOf(e.getMessage());
                LOG.log(
                        Level.SEVERE,
                        "The configuration of the landing '" + config.sink.type + "' is wrong, the sink stops: "
                                + e.getMessage(),
                        e);
                this.running.set(false);
                Solon.stop(1);
                return false;
            } catch (RuntimeException e) {
                this.landingError = String.valueOf(e.getMessage());
                long wait = backoffMs(attempt);
                String message = "The landing '" + config.sink.type + "' did not come up (attempt #" + attempt
                        + "), it is tried again in " + wait + "ms: " + e.getMessage();
                if (attempt == 1) {
                    // The first failure carries the stack trace: the message of the exception is
                    // often not enough to tell what went wrong (a timeout, a refused connection).
                    LOG.log(Level.WARNING, message, e);
                } else {
                    LOG.log(Level.WARNING, message);
                }
                sleep(wait);
            }
        }
        return false;
    }

    /**
     * Consume loop.
     */
    private void loop() {
        // The landing comes up before the first message is polled: a sink whose destination cannot
        // be reached consumes nothing, so nothing is lost while it waits for it.
        if (!createLanding()) {
            return;
        }
        // A batch that has already been polled but is not fully landed yet; it is kept while paused and processed
        // after resume
        List<MqMessage> pending = new ArrayList<>();

        while (running.get()) {
            try {
                logProgress();

                if (paused.get()) {
                    sleep(200L);
                    continue;
                }

                if (pending.isEmpty()) {
                    refreshTopics();
                    maintain();
                    warnWhenNoTopic(NO_TOPIC_INTERVAL_MS);
                    List<MqMessage> batch = consumer.poll(Duration.ofMillis(config.pollTimeoutMs));
                    if (batch == null || batch.isEmpty()) {
                        continue;
                    }
                    pending.addAll(batch);
                    polled.addAndGet(batch.size());
                    this.lastTopic = topicOf(batch);
                }

                if (paused.get()) {
                    // Paused while polling: the messages are kept first and processed after resume, nothing is lost
                    continue;
                }

                LandOutcome outcome = land(pending);
                if (outcome == LandOutcome.ABANDONED) {
                    // Landing failed and the sink is already shutting down: do not commit the offset, replay
                    // after restart
                    return;
                }
                if (outcome == LandOutcome.RETRY) {
                    // The batch waits (a message that cannot be decoded): it is tried again with
                    // the same messages
                    sleep(config.retryBackoffMs);
                    continue;
                }
                pending.clear();

                // The offset is committed only after the whole batch has been landed
                consumer.commit();
                commits.incrementAndGet();
            } catch (Exception e) {
                lastError = String.valueOf(e.getMessage());
                LOG.log(Level.WARNING, "Consume loop error: " + e.getMessage(), e);
                sleep(config.retryBackoffMs);
            }
        }
    }

    /**
     * Lands a batch of messages, retrying in place on failure.
     *
     * <p>A message that cannot be decoded is not retried here (it is broken for good): the decoder
     * skips it or fails the batch, depending on the policy of the poison messages. A landing that
     * fails is retried in place, because the failure may be transient (the destination is down)
     * and the data must not be lost.
     *
     * <p>A landing that fails <b>for good</b> (a value that is too long, a constraint that is
     * broken) is the one exception: the implementation says so by throwing a
     * {@link NonRetryableException}, and the policy of the landing decides what happens to it —
     * the batch waits for an operator ({@code block}, the default) or the change goes to the dead
     * letter and the rest of the batch is landed ({@code skip}).
     *
     * @param batch the polled messages
     * @return what happened to the batch
     */
    private LandOutcome land(List<MqMessage> batch) {
        List<SinkRecord> records;
        try {
            // The batch is decoded once: a message that cannot be decoded is broken for good, so
            // decoding it again on every attempt does not help.
            records = decoder.decode(batch);
        } catch (Exception e) {
            // The policy of the poison messages is 'block': the batch waits for an operator. The
            // dead letter can fail too: the batch then waits for it, because the dead letter is
            // the last copy of the messages that are skipped.
            decodeFailures.incrementAndGet();
            lastError = String.valueOf(e.getMessage());
            String reason = e instanceof PoisonMessageException && ((PoisonMessageException) e).deadLetterFailure()
                    ? "it cannot be written to the dead letter, it waits"
                    : "it waits (poison-policy=block)";
            String message = "The batch cannot be decoded, " + reason + " topic=" + topicOf(batch) + " messages="
                    + batch.size() + ": " + e.getMessage();
            // The sink lands nothing while it waits, so it is not ready: the readiness says that
            // the process is alive, not that it does its work.
            this.landingReady.set(false);
            this.landingError = "the batch cannot be decoded: " + e.getMessage();
            if (message.equals(lastDecodeError)) {
                // the same failure again: the stack trace is of no use any more
                LOG.log(Level.WARNING, message);
            } else {
                lastDecodeError = message;
                LOG.log(Level.SEVERE, message, e);
            }
            return LandOutcome.RETRY;
        }
        // The batch is decoded: the sink can land it, so it is ready again (the landing itself
        // says so when it fails).
        this.landingReady.set(true);
        this.landingError = "";
        if (records.isEmpty()) {
            return LandOutcome.LANDED;
        }
        // The changes that wait to be landed: a change that cannot be landed is dropped when the
        // policy of the landing is 'skip'.
        List<SinkRecord> pending = new ArrayList<>(records);
        int attempt = 0;
        long firstFailureAt = 0L;
        while (running.get()) {
            Exception failure = null;
            try {
                if (!pending.isEmpty()) {
                    writer.write(pending);
                    handled.addAndGet(pending.size());
                    batches.incrementAndGet();
                    lastLanded = pending.get(pending.size() - 1).summary();
                    lastSummary = "[SINK] " + lastLanded;
                }
                // the landing works: the sink is ready again
                this.landingReady.set(true);
                this.landingError = "";
                this.lastLandedAt = System.currentTimeMillis();
                return LandOutcome.LANDED;
            } catch (NonRetryableException e) {
                boolean skipped = false;
                try {
                    skipped = skipBroken(pending, e);
                } catch (DeadLetterWriteException dead) {
                    // The dead letter is the last copy of the change that would be dropped: when
                    // it cannot be written, the change must not be dropped either. The batch
                    // waits: the offset is not committed and nothing is lost.
                    failure = dead;
                }
                if (skipped) {
                    // the change is in the dead letter: the rest of the batch is landed
                    continue;
                }
                if (failure == null) {
                    failure = e;
                }
            } catch (DeadLetterWriteException e) {
                // The landing dropped a change and the dead letter cannot be written: the change
                // must not be dropped either. The batch waits: the offset is not committed and
                // nothing is lost.
                failure = e;
            } catch (Exception e) {
                failure = e;
            }
            // The batch is retried in place: the offset is not committed and nothing is lost.
            attempt++;
            failures.incrementAndGet();
            lastError = String.valueOf(failure.getMessage());
            // The landing does not work at the moment: the sink lands nothing while it waits, so
            // it is not ready (the readiness says that the process is alive, not that it does its
            // work).
            this.landingReady.set(false);
            this.landingError = String.valueOf(failure.getMessage());
            if (attempt == 1) {
                firstFailureAt = System.currentTimeMillis();
            }
            long elapsed = System.currentTimeMillis() - firstFailureAt;
            String message = "Landing failed (retry #" + attempt + ") topic=" + topicOf(batch) + " messages="
                    + batch.size() + " elapsed=" + elapsed + "ms: " + failure.getMessage();
            if (attempt == 1) {
                // The first failure carries the stack trace: the message of the exception is
                // often not enough to tell what went wrong (a constraint, a type, a timeout).
                // The retries only carry the message, a stack trace per second would drown
                // the log.
                LOG.log(Level.WARNING, message, failure);
            } else {
                LOG.log(Level.WARNING, message);
            }
            // The loop of the consumer is blocked here, so the progress line is written from
            // here: it is the heartbeat that tells the operator that the sink is alive but
            // stuck.
            logProgress();
            sleep(backoffMs(attempt));
        }
        return LandOutcome.ABANDONED;
    }

    /**
     * Puts a change that cannot be landed into the dead letter and drops it from the batch.
     *
     * <p>It is the policy {@code skip} that decides this: with the policy {@code block} the batch
     * waits for an operator, so that nothing is lost.
     *
     * @param pending the changes that wait to be landed
     * @param failure the failure of the landing
     * @return whether the change was skipped
     */
    private boolean skipBroken(List<SinkRecord> pending, NonRetryableException failure) {
        if (!"skip".equals(landingPolicy)) {
            return false;
        }
        SinkRecord broken = failure.record();
        if (broken == null) {
            // the implementation cannot tell which change it is: the batch waits
            return false;
        }
        int index = indexOf(pending, broken);
        if (index < 0) {
            return false;
        }
        // The change is written to the dead letter before it is dropped from the batch: the dead
        // letter is its last copy, so it must not leave the batch before it is safely written
        // there. When the write fails, the change stays in the batch: the offset is not
        // committed and nothing is lost.
        reportSkipped(broken, failure.getMessage());
        pending.remove(index);
        LOG.log(
                Level.SEVERE,
                "The change cannot be landed, it is skipped (landing-policy=skip): " + broken.summary() + ": "
                        + failure.getMessage());
        return true;
    }

    /**
     * Reports a change that was dropped: it is written to the dead letter and counted.
     *
     * <p>It is called by the landing itself, when its own policy skips a change, and by the sink,
     * when its landing policy does.
     *
     * <p>The change is written to the dead letter <b>first</b>: the dead letter is the last copy
     * of a change that is dropped, so the counters must not move and the batch must not go on
     * before the change is safely written there. When the write fails, the failure goes up and
     * the batch is retried in place: the offset is not committed and the change is not lost.
     *
     * @param record the change that was dropped
     * @param reason why it was dropped
     * @throws DeadLetterWriteException when the change cannot be written to the dead letter
     */
    private void reportSkipped(SinkRecord record, String reason) {
        if (record == null) {
            return;
        }
        deadLetter.write(record, reason);
        skipped.incrementAndGet();
        lastSkipped = record.summary();
    }

    /**
     * Finds a change in a list of changes.
     *
     * <p>The instance comes first: two changes of a batch can be equal (the same change twice),
     * and the one that is skipped is the one that failed.
     *
     * @param records the changes
     * @param record  the change to find
     * @return the index of the change, -1 when it is not in the list
     */
    private static int indexOf(List<SinkRecord> records, SinkRecord record) {
        for (int i = 0; i < records.size(); i++) {
            if (records.get(i) == record) {
                return i;
            }
        }
        for (int i = 0; i < records.size(); i++) {
            if (record.equals(records.get(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Normalizes the name of the policy of the landing.
     *
     * @param value the configured value
     * @return {@code block} or {@code skip}; an unknown value falls back to {@code block}, the
     *         policy that loses nothing
     */
    private static String normalizeLandingPolicy(String value) {
        if (value == null || value.isBlank()) {
            return "block";
        }
        String v = value.trim().toLowerCase(Locale.ROOT);
        if ("skip".equals(v)) {
            return "skip";
        }
        if (!"block".equals(v)) {
            LOG.warning("Unknown landing policy '" + value + "', the policy 'block' is used");
        }
        return "block";
    }

    /**
     * Writes the progress of the sink to the log.
     *
     * <p>It is written even when nothing happens: an idle sink and a stuck sink look the same
     * otherwise, and the operator has no way to tell them apart without the management API.
     *
     * <p>The line does not carry the marker of the log landing ({@code [SINK] }), so that the
     * parser of the end-to-end test does not read it as a change.
     */
    private void logProgress() {
        long interval = config.progressLogIntervalMs;
        if (interval <= 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastProgressTs < interval) {
            return;
        }
        lastProgressTs = now;
        MessageDecoder d = this.decoder;
        LOG.info("sink progress: polled=" + polled.get()
                + " handled=" + handled.get()
                + " batches=" + batches.get()
                + " commits=" + commits.get()
                + " failures=" + failures.get()
                + " poisoned=" + (d == null ? 0 : d.poisoned())
                + " uptime=" + ((now - startedAt) / 1000L) + "s"
                + " lastTopic=" + (lastTopic.isEmpty() ? "-" : lastTopic)
                + " last=" + (lastLanded.isEmpty() ? "-" : lastLanded)
                + " landingReady=" + landingReady.get()
                + (landingError.isEmpty() ? "" : " landingError=" + landingError)
                + (lastError.isEmpty() ? "" : " lastError=" + lastError));
    }

    /**
     * @param batch the polled messages
     * @return the topic of the first message of the batch, for the log of a failure
     */
    private static String topicOf(List<MqMessage> batch) {
        return batch.isEmpty() ? "" : String.valueOf(batch.get(0).getTopic());
    }

    private long backoffMs(int attempt) {
        long base = Math.max(1L, config.retryBackoffMs);
        long step = Math.min(attempt, 10);
        return Math.min(base * step, 30_000L);
    }

    /**
     * Refreshes the subscription, so that the topics that appeared while the sink runs are
     * consumed as well.
     *
     * <p>Some brokers have no server side subscription by pattern: the Redis Streams
     * implementation reads the registry of the topics, RocketMQ asks the name server. An
     * implementation with a server side subscription (Kafka) does nothing here.
     */
    private void refreshTopics() {
        if (config.mq.topics != null && !config.mq.topics.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastRescanTs < REFRESH_INTERVAL_MS) {
            return;
        }
        lastRescanTs = now;
        try {
            consumer.refresh();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to refresh the topics: " + e.getMessage());
        }
    }

    /**
     * Warns when the sink subscribes to no topic at all.
     *
     * <p>The sink that receives nothing looks alive: it polls, it commits nothing and its progress
     * line is the one of a sink that waits. The usual reason is that the two sides of the
     * pipeline do not agree: the capture publishes to another queue (another type), to another
     * broker (another instance) or in another environment (another namespace of the topics). The
     * warning names the three, so that the operator checks them.
     *
     * <p>The warning is not an error: the queue may hold no topic because the capture has not
     * published anything yet.
     *
     * <p>An implementation that resolves the pattern on the broker side (Kafka) does not know the
     * topics it subscribed to: it never warns.
     *
     * @param intervalMs the interval between two warnings
     */
    void warnWhenNoTopic(long intervalMs) {
        long now = System.currentTimeMillis();
        if (now - lastNoTopicTs < intervalMs) {
            return;
        }
        lastNoTopicTs = now;
        if (consumer == null || polled.get() > 0) {
            // something was polled: the subscription is not empty
            return;
        }
        List<String> topics = config.mq.topics;
        if (topics != null && !topics.isEmpty()) {
            // the topics are listed: the subscription is explicit
            return;
        }
        Collection<String> subscribed = consumer.subscribedTopics();
        if (subscribed != null && !subscribed.isEmpty()) {
            return;
        }
        LOG.warning("the sink subscribes to no topic: the queue holds no topic that matches the pattern "
                + config.mq.topicPattern + ". The capture publishes the changes and this sink reads them"
                + " back: the two must name the same queue (mq.type=" + config.mq.type + "), reach the same"
                + " broker and have the same environment (mq.env=" + config.mq.env + "), otherwise nothing"
                + " arrives here.");
    }

    /**
     * Maintains the subscription: the messages that a consumer that died left behind are handed
     * over to the consumers that are alive.
     *
     * <p>It is done whatever the way the topics were subscribed: a deployment that lists its
     * topics explicitly has no topic to discover, but the messages of a consumer that died still
     * have to be handed over. Otherwise they stay in the pending list of the group for ever, and
     * nobody ever reads them again.
     */
    private void maintain() {
        long now = System.currentTimeMillis();
        if (now - lastMaintainTs < MAINTAIN_INTERVAL_MS) {
            return;
        }
        lastMaintainTs = now;
        try {
            consumer.maintain();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to maintain the subscription: " + e.getMessage());
        }
    }

    /**
     * Interruptible sleep.
     *
     * @param millis milliseconds
     */
    private void sleep(long millis) {
        long deadline = System.currentTimeMillis() + millis;
        while (running.get() && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(Math.min(SLEEP_SLICE_MS, Math.max(1L, deadline - System.currentTimeMillis())));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Pauses consumption (no more polling, and no offset commit).
     */
    public void pause() {
        paused.set(true);
    }

    /**
     * Resumes consumption.
     */
    public void resume() {
        paused.set(false);
    }

    /**
     * Running status.
     *
     * @return status snapshot
     */
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("running", running.get());
        out.put("paused", paused.get());
        // The landing is up: the sink lands what it polls. A sink whose destination cannot be
        // reached waits for it and consumes nothing.
        out.put("landingReady", landingReady.get());
        out.put("landingError", landingError);
        out.put("instanceId", config.instanceId);

        Map<String, Object> mq = new LinkedHashMap<>();
        mq.put("type", config.mq.type);
        mq.put("groupId", config.mq.groupId);
        mq.put("env", config.mq.env);
        mq.put("topics", config.mq.topics);
        mq.put("topicPattern", config.mq.topicPattern);
        out.put("mq", mq);

        Map<String, Object> sink = new LinkedHashMap<>();
        sink.put("type", config.sink.type);
        out.put("sink", sink);

        MqConsumer c = this.consumer;
        out.put("subscribed", c == null ? List.of() : new ArrayList<>(c.subscribedTopics()));

        Map<String, Object> counters = new LinkedHashMap<>();
        counters.put("polled", polled.get());
        counters.put("handled", handled.get());
        counters.put("batches", batches.get());
        counters.put("failures", failures.get());
        counters.put("commits", commits.get());
        MessageDecoder d = this.decoder;
        counters.put("poisoned", d == null ? 0 : d.poisoned());
        counters.put("decodeFailures", decodeFailures.get());
        counters.put("skipped", skipped.get());
        DeadLetter dl = this.deadLetter;
        counters.put("deadLetterFailures", dl == null ? 0 : dl.failures());
        out.put("counters", counters);

        out.put("last", lastSummary);
        out.put("lastError", lastError);
        // The moment of the last landing: it tells a sink that has nothing to land from a sink
        // that is stuck.
        out.put("lastLandedAt", lastLandedAt);
        out.put("lastPoison", d == null ? "" : d.lastPoison());
        out.put("lastSkipped", lastSkipped);
        out.put("spi", spiStatus());
        return out;
    }

    /**
     * The readiness of the sink: whether it can land what it polls.
     *
     * <p>A sink whose destination cannot be reached lands nothing: it waits for the destination
     * (with a backoff) and consumes nothing. It is not ready then, so that the operator sees it
     * and the orchestrator does not send it traffic.
     *
     * <p>The sink is not ready either while it waits for an operator (a change that cannot be
     * landed and the policy of the landing is {@code block}): the batch waits, and the offset is
     * not committed.
     *
     * @return a snapshot with the key {@code ready} and the key {@code reason}
     */
    public Map<String, Object> readiness() {
        Map<String, Object> out = new LinkedHashMap<>();
        boolean running = this.running.get();
        boolean landing = this.landingReady.get();
        boolean ready = running && landing;
        out.put("ready", ready);
        out.put("reason", ready ? "the sink lands what it polls" : readinessReason(running));
        return out;
    }

    /**
     * Why the sink is not ready.
     *
     * @param running whether the sink runs
     * @return the reason
     */
    private String readinessReason(boolean running) {
        if (!running) {
            return "the sink is stopping";
        }
        String error = this.landingError;
        return error.isEmpty() ? "the landing is not up" : "the landing is not up: " + error;
    }

    /**
     * The implementations of the extension points that are on the classpath.
     *
     * @return the types
     */
    private Map<String, Object> spiStatus() {
        Map<String, Object> spi = new LinkedHashMap<>();
        spi.put("messageQueues", MqFactory.types());
        spi.put("sinks", SinkFactory.types());
        return spi;
    }

    /**
     * Reads the progress of the consumer group.
     *
     * <p>Every implementation exposes the positions it committed itself (Kafka asks the broker,
     * RocketMQ asks the broker as well, the Redis Streams keep the id of the last acknowledged
     * entry); an implementation that does not expose them returns an empty map.
     *
     * <p>The three kinds of progress are told apart, because they are not the same thing:
     * <ul>
     *     <li>{@code committed}: the offsets of the partitions (the Redis Streams have none, so
     *     they return nothing instead of a number that only looks like an offset);</li>
     *     <li>{@code positions}: the position of the group per topic, in the format of the
     *     implementation (the id of the entry for the Redis Streams);</li>
     *     <li>{@code pending}: the messages that were delivered but not acknowledged yet, the
     *     window that a crash would replay.</li>
     * </ul>
     *
     * @return the group id, the committed offsets, the positions and the pending messages
     */
    public Map<String, Object> offsets() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("groupId", config.mq.groupId);
        Map<String, Object> committed = new LinkedHashMap<>();
        Map<String, Object> positions = new LinkedHashMap<>();
        Map<String, Object> pending = new LinkedHashMap<>();
        try {
            MqConsumer c = this.consumer;
            if (c != null) {
                for (Map.Entry<String, Map<String, Long>> e :
                        c.committedOffsets().entrySet()) {
                    Map<String, Object> partitions = new LinkedHashMap<>();
                    for (Map.Entry<String, Long> p : e.getValue().entrySet()) {
                        partitions.put(p.getKey(), p.getValue());
                    }
                    committed.put(e.getKey(), partitions);
                }
                positions.putAll(c.committedPositions());
                pending.putAll(c.pendingMessages());
            }
        } catch (Exception e) {
            out.put("error", String.valueOf(e.getMessage()));
        }
        out.put("committed", committed);
        out.put("positions", positions);
        out.put("pending", pending);
        return out;
    }

    /**
     * The options of the message queue.
     *
     * <p>They are read from {@code cdc.sink.mq.options.*}; every implementation only reads the
     * keys it knows, so a configuration can carry the options of several implementations at the
     * same time.
     *
     * @return the options of the implementation
     */
    private SpiOptions mqOptions() {
        return SpiOptions.namespace(props, MQ_OPTIONS);
    }

    /**
     * The options of the landing.
     *
     * <p>They are read from {@code cdc.sink.sink.options.*}; every implementation only reads the
     * keys it knows, so a configuration can carry the options of several implementations at the
     * same time.
     *
     * @return the options of the implementation
     */
    private SpiOptions sinkOptions() {
        return SpiOptions.namespace(props, SINK_OPTIONS);
    }

    /**
     * @return configuration
     */
    public SinkConfig config() {
        return config;
    }

    /**
     * Sets the configuration of the sink.
     *
     * <p>The application injects it; a test sets it itself, because the application is not
     * started in a test.
     *
     * @param config the configuration
     */
    void setConfig(SinkConfig config) {
        this.config = config;
    }

    /**
     * What happened to a batch of messages.
     */
    private enum LandOutcome {

        /**
         * The batch was landed: every change of it, or every change but the ones that were
         * skipped (they are in the dead letter).
         */
        LANDED,

        /**
         * The batch cannot be landed yet (a message that cannot be decoded): it is tried again
         * with the same messages.
         */
        RETRY,

        /**
         * The sink is shutting down: the batch is abandoned, the offset is not committed and
         * the batch is replayed after a restart.
         */
        ABANDONED
    }
}
