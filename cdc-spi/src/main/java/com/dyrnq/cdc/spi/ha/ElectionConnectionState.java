package com.dyrnq.cdc.spi.ha;

/**
 * The state of the connection of a leader election to the backend it uses.
 *
 * <p>The state says what the process may still do with the leadership:
 *
 * <ul>
 *     <li>{@link #CONNECTED} — the connection to the backend is up. The state of the election can
 *     be read, and the leadership can be held;</li>
 *     <li>{@link #DISCONNECTED} — the connection to the backend is broken, but the session (or the
 *     lease) of the backend can still be alive: the lock of the process can still be held, and
 *     nobody else can take it. What the backend holds is not known any more, so the capture has to
 *     read the state of the election again as soon as the connection is back;</li>
 *     <li>{@link #LOST} — the session (or the lease) of the backend is gone for good: the lock
 *     cannot be held any more, and the process is not the leader any more, whatever it thinks;</li>
 *     <li>{@link #UNKNOWN} — the backend does not tell the state of its connection.</li>
 * </ul>
 *
 * <p>The distinction between {@link #DISCONNECTED} and {@link #LOST} is the one that matters: the
 * first one is a temporary failure (the lock may still be held), the second one is the end of the
 * leadership.
 */
public enum ElectionConnectionState {

    /**
     * The connection to the backend is up.
     */
    CONNECTED,

    /**
     * The connection to the backend is broken, but the session (or the lease) can still be alive.
     */
    DISCONNECTED,

    /**
     * The session (or the lease) of the backend is gone: the leadership cannot be held any more.
     */
    LOST,

    /**
     * The backend does not tell the state of its connection.
     */
    UNKNOWN
}
