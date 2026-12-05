package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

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
        assertTrue(CaptureService.isReady(true, true, true, true, true, 0), "a leader that captures is not ready");
        assertFalse(CaptureService.isReady(true, true, true, true, false, 0), "a leader without a source is ready");
        assertFalse(CaptureService.isReady(true, true, true, false, false, 0), "a leader that does not run is ready");
        assertFalse(
                CaptureService.isReady(false, false, true, false, false, 0), "a capture that does not run is ready");
        assertTrue(CaptureService.isReady(false, false, true, true, true, 0), "a capture that captures is not ready");
        assertFalse(
                CaptureService.isReady(true, false, false, false, false, 0), "a capture that does not run is ready");
    }

    @Test
    @DisplayName("the reason of the readiness says what is wrong")
    void theReasonSaysWhatIsWrong() {
        assertTrue(
                CaptureService.readinessReason(false, false, false, false, false, 0, "")
                        .contains("does not run"),
                "the reason does not say that the capture does not run");
        assertTrue(
                CaptureService.readinessReason(false, false, true, true, false, 0, "")
                        .contains("not connected"),
                "the reason does not say that the source is not connected");
        assertTrue(
                CaptureService.readinessReason(true, false, true, false, false, 0, "")
                        .contains("standby"),
                "the reason does not say that the capture waits for the leader");
        assertTrue(
                CaptureService.readinessReason(true, false, true, false, false, 3, "the storage is broken")
                        .contains("the storage is broken"),
                "the reason does not say why the takeover fails");
    }
}
