package com.dyrnq.cdc.capture;

/**
 * The phase of a capture: what the process is doing right now.
 *
 * <p>The role alone does not say it: a standby that waits for the leader and a standby whose
 * takeover keeps failing are both a standby, and the operator has to tell them apart. The phase
 * answers that question.
 */
enum CapturePhase {

    /**
     * The process waits for the leader: it is a standby and it does not capture.
     *
     * <p>It is the healthy state of a replica that is not the leader.
     */
    WAITING("waiting"),

    /**
     * The process holds the lock of the election and it takes over: it reads the offset of the
     * storage and it connects to the source.
     *
     * <p>The phase stays the same when the takeover fails: the failures are counted and the
     * reason is in {@code ha.takeoverError}.
     */
    TAKING_OVER("taking-over"),

    /**
     * The process is the leader and it captures.
     */
    CAPTURING("capturing"),

    /**
     * The process lost the leadership: another leader took the lock, or the write of the offset
     * was fenced out. It does not capture any more.
     */
    FENCED("fenced");

    /**
     * The name of the phase in the status.
     */
    private final String label;

    CapturePhase(String label) {
        this.label = label;
    }

    /**
     * @return the name of the phase in the status
     */
    String label() {
        return label;
    }
}
