package com.dyrnq.cdc.capture;

/**
 * The signal that wakes the election loop up when the state of the election changes.
 *
 * <p>The loop waits on the signal instead of sleeping: a notification of the election cuts the
 * wait short, so that the capture reads the state of the lock at once instead of waiting for the
 * next poll. The wait is bounded by the interval of the poll all the same: a backend that cannot
 * notify, or a notification that is lost, only costs the delay of one poll.
 *
 * <p>The signal does not say what changed: the loop reads the real state of the election when it
 * wakes up. A notification that is repeated, out of order or late therefore does not change the
 * role of the process.
 */
class ElectionSignal {

    /**
     * Whether a change is waiting to be handled.
     */
    private boolean changed;

    /**
     * Tells that the state of the election changed.
     *
     * <p>The call does not wait for the loop: it only leaves a mark for it, so that it can pick the
     * change up as soon as it comes back from its wait.
     */
    synchronized void signal() {
        this.changed = true;
        notifyAll();
    }

    /**
     * Waits for a change of the election, or for the time of the poll to be over.
     *
     * @param timeoutMs how long the wait lasts when nothing happens
     * @return whether a change was told while the wait lasted
     */
    synchronized boolean await(long timeoutMs) {
        if (changed) {
            // a change that was told while the loop was busy is handled now
            changed = false;
            return true;
        }
        if (timeoutMs <= 0) {
            // the poll is switched off: the loop does not wait at all (a wait of zero would wait
            // for ever)
            return false;
        }
        try {
            wait(timeoutMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        boolean told = changed;
        changed = false;
        return told;
    }
}
