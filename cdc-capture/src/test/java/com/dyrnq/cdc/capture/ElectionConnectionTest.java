package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.ha.ElectionConnectionListener;
import com.dyrnq.cdc.spi.ha.ElectionConnectionState;
import com.dyrnq.cdc.spi.ha.LeaderElector;

/**
 * The state of the connection of the backend of the election.
 *
 * <p>The state says whether the leadership can still be held: the backends whose lock is released
 * by the failure of the connection itself lose it with the connection, while the backend of
 * zookeeper holds an ephemeral node that stays as long as its session stays alive. The capture
 * keeps the leadership while the session can be alive, and gives it up at once when the session is
 * gone.
 */
class ElectionConnectionTest {

    /**
     * An election that tells the state of its connection.
     */
    private static final class ConnectionElector implements LeaderElector {

        private final List<ElectionConnectionState> states = new ArrayList<>();

        private ElectionConnectionListener listener;

        @Override
        public boolean tryAcquire() {
            return false;
        }

        @Override
        public boolean verify() {
            return true;
        }

        @Override
        public boolean isLeader() {
            return false;
        }

        @Override
        public void release() {}

        @Override
        public String type() {
            return "connection";
        }

        @Override
        public boolean addConnectionListener(ElectionConnectionListener listener) {
            this.listener = listener;
            return true;
        }

        /**
         * Tells the listener that the state of the connection changed.
         *
         * @param state the new state
         */
        void tell(ElectionConnectionState state) {
            this.states.add(state);
            if (listener != null) {
                listener.connectionChanged(state, "the state of the connection changed");
            }
        }
    }

    /**
     * A capture that runs in the HA mode.
     *
     * @return the service
     */
    private static CaptureService service() {
        CaptureConfig config = new CaptureConfig();
        config.ha.enabled = Boolean.TRUE;
        CaptureService service = new CaptureService();
        service.setConfig(config);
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
    @DisplayName("the loss of the session wakes the loop up")
    void theLossOfTheSessionWakesTheLoopUp() {
        CaptureService service = service();
        ConnectionElector elector = new ConnectionElector();
        service.listenToTheConnection(elector);

        elector.tell(ElectionConnectionState.LOST);

        long start = System.currentTimeMillis();
        assertTrue(service.awaitTheElectionChange(30_000), "the loop was not woken up");
        assertTrue(System.currentTimeMillis() - start < 1000, "the loop waited for the poll");
    }

    @Test
    @DisplayName("the loss of the session costs the leadership")
    void theLossOfTheSessionCostsTheLeadership() {
        CaptureService service = service();
        ConnectionElector elector = new ConnectionElector();
        service.listenToTheConnection(elector);

        assertFalse(service.theLeadershipIsLost(), "the leadership is lost before anything happened");

        // a temporary failure: the session can still be alive, the leadership can still be held
        elector.tell(ElectionConnectionState.DISCONNECTED);
        assertFalse(service.theLeadershipIsLost(), "a temporary failure costs the leadership");

        // the session is gone: the leadership is gone with it
        elector.tell(ElectionConnectionState.LOST);
        assertTrue(service.theLeadershipIsLost(), "the loss of the session does not cost the leadership");
    }

    @Test
    @DisplayName("the notification does not change the role of the process")
    void theNotificationDoesNotChangeTheRole() {
        CaptureService service = service();
        ConnectionElector elector = new ConnectionElector();
        service.listenToTheConnection(elector);

        // the notification wakes the loop up: the loop is the one that reads the real state of the
        // election and that changes the role of the process. The notification itself activates
        // nothing, so it cannot race with a takeover that is running.
        elector.tell(ElectionConnectionState.LOST);

        assertEquals("standby", ha(service).get("role"), "the role of the process changed on its own");
    }

    @Test
    @DisplayName("the status tells the state of the connection")
    void theStatusTellsTheStateOfTheConnection() {
        CaptureService service = service();
        ConnectionElector elector = new ConnectionElector();
        service.listenToTheConnection(elector);

        assertEquals("unknown", ha(service).get("connectionState"), "the state of the connection is not told");

        elector.tell(ElectionConnectionState.DISCONNECTED);
        assertEquals("disconnected", ha(service).get("connectionState"), "the disconnection is not told");

        elector.tell(ElectionConnectionState.LOST);
        assertEquals("lost", ha(service).get("connectionState"), "the loss of the session is not told");

        elector.tell(ElectionConnectionState.CONNECTED);
        assertEquals("connected", ha(service).get("connectionState"), "the connection that came back is not told");
    }

    @Test
    @DisplayName("an election that cannot tell the state of its connection keeps the unknown one")
    void anElectionThatCannotTellTheStateKeepsTheUnknownOne() {
        CaptureService service = service();
        service.listenToTheConnection(new LeaderElector() {

            @Override
            public boolean tryAcquire() {
                return false;
            }

            @Override
            public boolean verify() {
                return true;
            }

            @Override
            public boolean isLeader() {
                return false;
            }

            @Override
            public void release() {}

            @Override
            public String type() {
                return "silent";
            }
        });

        assertEquals("unknown", ha(service).get("connectionState"), "the state of the connection is not told");
        assertFalse(service.theLeadershipIsLost(), "the leadership is lost without a reason");
    }
}
