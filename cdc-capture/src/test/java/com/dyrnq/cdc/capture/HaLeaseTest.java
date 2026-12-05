package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The lease of the leadership and the interval of its check.
 *
 * <p>The lease of the backend (the key of redis, the session of the database, the node of
 * zookeeper) is renewed every time the capture verifies its leadership, and the connection of a
 * standby is used every time it tries to take the lock. A lease that expires before it is renewed
 * costs the leadership over and over again, and the stream is interrupted every time: the capture
 * refuses such a combination instead.
 */
class HaLeaseTest {

    @Test
    @DisplayName("a lease that is not longer than the interval of the check is refused")
    void aLeaseThatExpiresBeforeTheCheckIsRefused() {
        IllegalStateException e = assertThrows(
                IllegalStateException.class, () -> CaptureService.checkTheLeaseIsRenewable(5_000L, 5_000L, 5_000L));
        assertTrue(e.getMessage().contains("lease-check-interval"), e.getMessage());
        assertTrue(e.getMessage().contains("lease-ms"), e.getMessage());
    }

    @Test
    @DisplayName("a lease that is shorter than the interval of the check is refused")
    void aLeaseThatIsShorterThanTheCheckIsRefused() {
        assertThrows(
                IllegalStateException.class, () -> CaptureService.checkTheLeaseIsRenewable(4_000L, 5_000L, 5_000L));
    }

    @Test
    @DisplayName("a lease that is not longer than the interval of a standby is refused")
    void aLeaseThatExpiresBeforeTheStandbyIsRefused() {
        // the connection of a standby is used every retry-interval: a lease that is shorter than
        // that interval closes the connection of the standby under its feet
        IllegalStateException e = assertThrows(
                IllegalStateException.class, () -> CaptureService.checkTheLeaseIsRenewable(5_000L, 1_000L, 10_000L));
        assertTrue(e.getMessage().contains("retry-interval"), e.getMessage());
    }

    @Test
    @DisplayName("a lease that is longer than the interval of the capture is accepted")
    void aLeaseThatIsLongerThanTheCheckIsAccepted() {
        assertDoesNotThrow(() -> CaptureService.checkTheLeaseIsRenewable(10_000L, 5_000L, 5_000L));
        assertDoesNotThrow(() -> CaptureService.checkTheLeaseIsRenewable(5_001L, 5_000L, 5_000L));
    }

    @Test
    @DisplayName("a backend without a lease is accepted")
    void aBackendWithoutALeaseIsAccepted() {
        // the backend does not tell how long its lease is: there is nothing to check
        assertDoesNotThrow(() -> CaptureService.checkTheLeaseIsRenewable(0L, 5_000L, 5_000L));
        assertDoesNotThrow(() -> CaptureService.checkTheLeaseIsRenewable(-1L, 5_000L, 5_000L));
    }
}
