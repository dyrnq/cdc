package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorListener;

/**
 * The capture checks the lock as soon as the election tells that it changed.
 *
 * <p>The backends that can watch their election (the one of zookeeper watches the nodes of the
 * election) tell the capture when the leadership was taken or given back, and the loop checks the
 * lock at once instead of waiting for its next poll. The backends that cannot tell a change keep
 * the poll.
 */
class ElectionChangeTest {

    /**
     * An election that cannot tell a change: the default of the SPI.
     */
    private static class SilentElector implements LeaderElector {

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
    }

    /**
     * An election that tells the changes of the lock.
     */
    private static final class NotifyingElector extends SilentElector {

        private LeaderElectorListener listener;

        @Override
        public boolean addListener(LeaderElectorListener listener) {
            this.listener = listener;
            return true;
        }

        /**
         * Tells the listener that the state of the election changed.
         *
         * @param reason the reason of the change
         */
        void tell(String reason) {
            if (listener != null) {
                listener.electionChanged(reason);
            }
        }
    }

    @Test
    @DisplayName("the change of the election wakes the loop up")
    void theChangeWakesTheLoopUp() {
        CaptureService service = new CaptureService();
        NotifyingElector elector = new NotifyingElector();
        service.listenToTheElection(elector);

        elector.tell("the candidates of the election changed");

        long start = System.currentTimeMillis();
        assertTrue(service.awaitTheElectionChange(30_000), "the loop was not woken up");
        assertTrue(System.currentTimeMillis() - start < 1000, "the loop waited for the poll");
    }

    @Test
    @DisplayName("an election that cannot tell a change: the poll takes over")
    void thePollTakesOver() {
        CaptureService service = new CaptureService();
        service.listenToTheElection(new SilentElector());

        long start = System.currentTimeMillis();
        assertFalse(service.awaitTheElectionChange(300), "something was told");
        assertTrue(System.currentTimeMillis() - start >= 250, "the wait was too short");
    }
}
