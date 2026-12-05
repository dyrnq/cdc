package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests of the signal that wakes the election loop up when the state of the election changes.
 *
 * <p>The signal is only a hint: the loop reads the real state of the election when it wakes up.
 * What matters is that the wait is cut short, and that it is bounded all the same.
 */
class ElectionSignalTest {

    @Test
    @DisplayName("a change that is told while nobody waits is not lost")
    void aChangeIsNotLost() {
        ElectionSignal signal = new ElectionSignal();

        signal.signal();

        long start = System.currentTimeMillis();
        assertTrue(signal.await(5000), "the change was lost");
        assertTrue(System.currentTimeMillis() - start < 1000, "the wait did not end at once");
    }

    @Test
    @DisplayName("a change that comes during the wait ends it at once")
    void aChangeEndsTheWait() throws Exception {
        ElectionSignal signal = new ElectionSignal();

        Thread notifier = new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            signal.signal();
        });
        notifier.setDaemon(true);
        notifier.start();

        long start = System.currentTimeMillis();
        assertTrue(signal.await(30_000), "the change was not told");
        long took = System.currentTimeMillis() - start;
        assertTrue(took < 10_000, "the wait was not cut short: " + took + "ms");
        notifier.join(5000);
    }

    @Test
    @DisplayName("nothing happens: the wait lasts until the time of the poll is over")
    void theWaitIsBounded() {
        ElectionSignal signal = new ElectionSignal();

        long start = System.currentTimeMillis();
        assertFalse(signal.await(300), "something was told");
        long took = System.currentTimeMillis() - start;
        assertTrue(took >= 250, "the wait was too short: " + took + "ms");
    }

    @Test
    @DisplayName("a poll that is switched off does not wait at all")
    void aPollThatIsOffDoesNotWait() {
        ElectionSignal signal = new ElectionSignal();

        long start = System.currentTimeMillis();
        assertFalse(signal.await(0), "something was told");
        assertTrue(System.currentTimeMillis() - start < 1000, "the wait did not end at once");
    }
}
