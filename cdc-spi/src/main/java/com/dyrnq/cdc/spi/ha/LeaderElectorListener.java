package com.dyrnq.cdc.spi.ha;

/**
 * A change of the state of an election, told to a listener.
 *
 * <p>The backends that can watch their election (the one of zookeeper watches the nodes of the
 * election) tell their listener as soon as something changes: a candidate joined, a candidate left,
 * the lock was taken or given back. The capture does not have to wait for its next poll to notice
 * it then, and the takeover of a leader that stopped gracefully happens at once instead of one poll
 * later.
 *
 * <p><b>The notification is a hint, not a decision</b>: the capture reads the real state of the
 * election when it wakes up, so a notification that is repeated, out of order or lost does not
 * change the role of the process. The poll stays the safety net: it is what the capture falls back
 * on when the backend cannot tell anything.
 */
public interface LeaderElectorListener {

    /**
     * The state of the election may have changed.
     *
     * @param reason a short description of what happened, for the log of the capture
     */
    void electionChanged(String reason);
}
