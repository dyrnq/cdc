package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.sink.testing.FakeMqProvider;
import com.dyrnq.cdc.sink.testing.FakeSinkProvider;
import com.dyrnq.cdc.spi.mq.MqMessage;

/**
 * Tests of the start of the sink: the destination is not always there when the sink starts.
 *
 * <p>The queue and the landing are the fakes of the tests (they are registered with the Java SPI
 * in the resources of the tests), so that the sink can be started without a broker and without a
 * destination.
 */
class SinkServiceStartupTest {

    /**
     * The time the tests wait for the sink to do something (milliseconds).
     */
    private static final long TIMEOUT_MS = 10_000L;

    /**
     * The fakes are shared by the tests of the module: they are reset before each of them.
     */
    @BeforeEach
    void resetTheFakes() {
        FakeSinkProvider.reset();
        FakeMqProvider.reset();
    }

    /**
     * The state of the fakes does not leave this class either: a test that runs after it would
     * find a landing that never comes up.
     */
    @AfterEach
    void resetTheFakesAfterwards() {
        FakeSinkProvider.reset();
        FakeMqProvider.reset();
    }

    /**
     * @param key the key of the change
     * @return a message that carries the change
     */
    private static MqMessage message(String key) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.TS, "1700000000000");
        String body = "{\"op\":0,\"row\":{\"id\":" + key + ",\"__cdc_f_ts\":1700000000000}}";
        return new MqMessage("flink.demo.t_order", key, body.getBytes(StandardCharsets.UTF_8), headers);
    }

    /**
     * @return the batch of the tests: two changes
     */
    private static List<MqMessage> batch() {
        List<MqMessage> batch = new ArrayList<>();
        batch.add(message("1"));
        batch.add(message("2"));
        return batch;
    }

    /**
     * Starts a sink that consumes the batch of the tests.
     *
     * @param dir the directory of the dead letter
     * @return the sink
     */
    private static SinkService service(Path dir) {
        SinkConfig config = new SinkConfig();
        config.mq.type = FakeMqProvider.TYPE;
        config.mq.groupId = "cdc-sink-startup-test";
        config.mq.topics = List.of("flink.demo.t_order");
        config.sink.type = FakeSinkProvider.TYPE;
        config.landingPolicy = "block";
        config.deadLetterDir = dir.toString();
        config.retryBackoffMs = 10L;
        config.progressLogIntervalMs = 0L;
        SinkService service = new SinkService();
        service.setConfig(config);
        return service;
    }

    /**
     * Waits for a condition.
     *
     * @param condition the condition
     * @throws InterruptedException when the wait is interrupted
     */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
    }

    @Test
    @DisplayName("the sink waits for the landing that does not come up and goes on when it does")
    void theSinkWaitsForTheLanding(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        // the destination does not answer the first two times
        FakeSinkProvider.failsFirstCreations(2);
        SinkService service = service(dir);
        try {
            service.startConsuming();

            // the sink goes on as soon as the landing comes up: the batch is landed
            await(() -> FakeSinkProvider.writer() != null
                    && FakeSinkProvider.writer().calls() >= 1
                    && FakeMqProvider.consumer().commits() > 0);

            assertEquals(2, FakeSinkProvider.writer().landed().size(), "the batch was not landed");
            assertEquals(1, FakeMqProvider.consumer().commits(), "the offset was not committed");
            assertTrue((Boolean) service.status().get("landingReady"), "the landing is not up");
            assertEquals("", service.status().get("landingError"), "the landing holds an error");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the sink consumes nothing while the landing does not come up")
    void theSinkConsumesNothingWhileTheLandingIsDown(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        // the destination never answers
        FakeSinkProvider.failsFirstCreations(Integer.MAX_VALUE);
        SinkService service = service(dir);
        try {
            service.startConsuming();

            // the sink is up, but the landing is not: it consumes nothing
            await(() -> !"".equals(service.status().get("landingError")));

            assertFalse((Boolean) service.status().get("landingReady"), "the landing is up although it is not");
            assertEquals(
                    0, FakeMqProvider.consumer().commits(), "the offset was committed although nothing was landed");
            assertEquals(0, FakeMqProvider.consumer().polls(), "the queue was polled although nothing can be landed");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the sink maintains its subscription even when the topics are explicit")
    void theSinkMaintainsItsSubscription(@TempDir Path dir) throws Exception {
        // The topics of the service are explicit: the sink has no topic to discover, but the
        // messages that a consumer that died left behind still have to be handed over to
        // somebody, whatever the way the topics were subscribed.
        FakeMqProvider.messages(batch());
        SinkService service = service(dir);
        try {
            service.startConsuming();

            await(() -> FakeMqProvider.consumer() != null
                    && FakeMqProvider.consumer().maintains() > 0);

            assertTrue(
                    FakeMqProvider.consumer().maintains() > 0,
                    "the subscription was not maintained: the messages of a consumer that died would stay pending");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the sink that subscribes to no topic says what the two sides must agree on")
    void theSinkWarnsWhenItSubscribesToNoTopic(@TempDir Path dir) throws Exception {
        // The topics are not listed: the sink discovers them in the queue. The queue of the tests
        // holds none, which is what a sink that reaches another broker than the capture sees.
        SinkConfig config = new SinkConfig();
        config.mq.type = FakeMqProvider.TYPE;
        config.mq.groupId = "cdc-sink-startup-test";
        config.mq.topics = List.of();
        config.sink.type = FakeSinkProvider.TYPE;
        config.landingPolicy = "block";
        config.deadLetterDir = dir.toString();
        config.retryBackoffMs = 10L;
        config.progressLogIntervalMs = 0L;
        SinkService service = new SinkService();
        service.setConfig(config);

        Logger logger = Logger.getLogger(SinkService.class.getName());
        List<String> lines = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        logger.addHandler(handler);
        try {
            service.startConsuming();
            await(() -> FakeMqProvider.consumer() != null);

            service.warnWhenNoTopic(0L);

            // the warning names the three points on which the two sides of the pipeline must agree
            String warning = lines.stream()
                    .filter(l -> l.contains("subscribes to no topic"))
                    .findFirst()
                    .orElse("the sink did not warn about the empty subscription: " + lines);
            assertTrue(warning.contains("mq.type=" + FakeMqProvider.TYPE), warning);
            assertTrue(warning.contains("mq.env=PROD"), warning);
            assertTrue(warning.contains("the same broker"), warning);
        } finally {
            service.stop();
            logger.removeHandler(handler);
        }
    }

    @Test
    @DisplayName("the options of the landing are checked before the sink consumes anything")
    void theOptionsOfTheLandingAreChecked(@TempDir Path dir) {
        // the options of the landing are wrong
        FakeSinkProvider.wrongConfiguration("the option 'url' of the landing is required");
        SinkService service = service(dir);
        try {
            // the sink does not start: the wrong configuration is refused on the thread that
            // starts the sink, not by a worker that dies without a trace
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, service::startConsuming);
            assertTrue(e.getMessage().contains("url"), e.getMessage());
            assertFalse((Boolean) service.status().get("running"), "the sink is running");
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("a landing whose configuration is wrong stops the sink instead of leaving a zombie")
    void aWrongConfigurationStopsTheSink(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(batch());
        // the configuration of the landing is only found when the landing is created
        FakeSinkProvider.wrongConfigurationAtCreation("the option 'url' of the landing is required");
        SinkService service = service(dir);
        try {
            service.startConsuming();

            // the sink does not stay up and do nothing: it stops and says what is wrong
            await(() -> !Boolean.TRUE.equals(service.status().get("running")));

            assertFalse((Boolean) service.status().get("running"), "the sink is still running");
            assertTrue(
                    String.valueOf(service.status().get("landingError")).contains("url"),
                    "the error of the configuration is not reported: "
                            + service.status().get("landingError"));
            assertEquals(
                    0, FakeMqProvider.consumer().polls(), "the queue was polled although the landing cannot come up");
        } finally {
            service.stop();
        }
    }
}
