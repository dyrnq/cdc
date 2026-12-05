package com.dyrnq.cdc.spi.ha;

/**
 * A change of the state of the connection of an election, told to a listener.
 *
 * <p>The backends that can tell it say it as soon as it happens: the connection to the backend
 * broke, the session of the backend expired, the connection is back. The capture does not have to
 * wait for its next poll to know that it has to give the leadership up (or that it may keep it).
 *
 * <p><b>The notification is a hint, not a decision</b>: the capture reads the real state of the
 * election when it wakes up, so a notification that is repeated, out of order or lost does not
 * change the role of the process. The poll stays the safety net.
 */
public interface ElectionConnectionListener {

    /**
     * The state of the connection of the backend changed.
     *
     * @param state  the new state of the connection
     * @param reason a short description of what happened, for the log of the capture
     */
    void connectionChanged(ElectionConnectionState state, String reason);
}
