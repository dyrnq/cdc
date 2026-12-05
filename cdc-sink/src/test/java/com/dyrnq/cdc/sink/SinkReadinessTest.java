package com.dyrnq.cdc.sink;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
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
 * The readiness of the sink: whether it can land what it polls.
 *
 * <p>A sink whose destination cannot be reached lands nothing: it waits for the destination and
 * consumes nothing. The readiness says so, instead of the sink looking healthy and doing nothing.
 */
class SinkReadinessTest {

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
     * Starts a sink that consumes one change.
     *
     * @param dir the directory of the dead letter
     * @return the sink
     */
    private static SinkService service(Path dir) {
        SinkConfig config = new SinkConfig();
        config.mq.type = FakeMqProvider.TYPE;
        config.mq.groupId = "cdc-sink-readiness-test";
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
    @DisplayName("the sink is ready when its landing is up")
    void theSinkIsReadyWhenTheLandingIsUp(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(List.of(message("1")));
        SinkService service = service(dir);
        try {
            service.startConsuming();

            await(() -> Boolean.TRUE.equals(service.readiness().get("ready")));

            Map<String, Object> state = service.readiness();
            assertTrue((Boolean) state.get("ready"), "the sink is not ready although it lands what it polls");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("lands"),
                    "the reason does not say that the sink lands: " + state.get("reason"));
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the sink is not ready when its destination cannot be reached")
    void theSinkIsNotReadyWithoutADestination(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(List.of(message("1")));
        // the destination never answers
        FakeSinkProvider.failsFirstCreations(Integer.MAX_VALUE);
        SinkService service = service(dir);
        try {
            service.startConsuming();

            await(() -> !"".equals(service.status().get("landingError")));

            Map<String, Object> state = service.readiness();
            assertFalse((Boolean) state.get("ready"), "the sink is ready although it lands nothing");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("the destination cannot be reached"),
                    "the reason does not say what is wrong: " + state.get("reason"));
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the sink is not ready while it waits for an operator")
    void theSinkIsNotReadyWhileItWaits(@TempDir Path dir) throws Exception {
        // The change cannot be landed for good and the policy of the landing is 'block': the
        // batch waits for an operator, and the sink lands nothing.
        FakeMqProvider.messages(List.of(message("1")));
        FakeSinkProvider.failsOn("1");
        SinkService service = service(dir);
        try {
            service.startConsuming();

            await(() -> !Boolean.TRUE.equals(service.readiness().get("ready")));

            Map<String, Object> state = service.readiness();
            assertFalse((Boolean) state.get("ready"), "the sink is ready although it waits for an operator");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("the landing is not up"),
                    "the reason does not say what is wrong: " + state.get("reason"));
        } finally {
            service.stop();
        }
    }

    @Test
    @DisplayName("the status tells the moment of the last landing")
    void theStatusTellsTheLastLanding(@TempDir Path dir) throws Exception {
        FakeMqProvider.messages(List.of(message("1")));
        SinkService service = service(dir);
        try {
            service.startConsuming();

            await(() -> (Long) service.status().get("lastLandedAt") > 0L);

            Map<String, Object> status = service.status();
            assertTrue((Long) status.get("lastLandedAt") > 0L, "the status does not say when the sink landed");
        } finally {
            service.stop();
        }
    }

    /**
     * A message whose body cannot be decoded.
     *
     * @return a message that is broken for good
     */
    private static MqMessage brokenMessage() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(CdcHeaders.DB, "demo");
        headers.put(CdcHeaders.TABLE, "t_order");
        headers.put(CdcHeaders.TS, "1700000000000");
        return new MqMessage("flink.demo.t_order", "1", "{not a change".getBytes(StandardCharsets.UTF_8), headers);
    }

    @Test
    @DisplayName("the sink is not ready while a message cannot be decoded")
    void theSinkIsNotReadyWhileAMessageCannotBeDecoded(@TempDir Path dir) throws Exception {
        // The message is broken for good and the policy of the poison messages is 'block': the
        // batch waits for an operator and the sink lands nothing.
        FakeMqProvider.messages(List.of(brokenMessage()));
        SinkService service = service(dir);
        service.config().poisonPolicy = "block";
        try {
            service.startConsuming();

            // The wait is on the failure itself and not on the readiness: a sink that is starting
            // up is not ready either, and its reason is the one of the start.
            await(() -> String.valueOf(service.status().get("landingError")).contains("cannot be decoded"));

            Map<String, Object> state = service.readiness();
            assertFalse((Boolean) state.get("ready"), "the sink is ready although it lands nothing");
            assertTrue(
                    String.valueOf(state.get("reason")).contains("cannot be decoded"),
                    "the reason does not say what is wrong: " + state.get("reason"));

            Map<String, Object> status = service.status();
            assertFalse((Boolean) status.get("landingReady"), "the status says that the landing is up");
            assertFalse(
                    String.valueOf(status.get("landingError")).isEmpty(),
                    "the status does not say what is wrong: " + status.get("landingError"));
        } finally {
            service.stop();
        }
    }
}
