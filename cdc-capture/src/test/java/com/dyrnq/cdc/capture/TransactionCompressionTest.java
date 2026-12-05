package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The transactions that the source compresses.
 *
 * <p>The source that runs with {@code binlog_transaction_compression=ON} writes a whole transaction
 * as one event of the binlog (the type 40), and the rows of the transaction are inside it. The
 * capture cannot decode them, so it does not start: it would publish nothing, and the position
 * would move past the transactions it cannot read.
 */
class TransactionCompressionTest {

    @Test
    @DisplayName("a source that does not compress its transactions starts")
    void aSourceWithoutCompressionIsAccepted() {
        assertNull(
                CaptureService.transactionCompressionProblem("OFF"), "the source does not compress its transactions");
    }

    @Test
    @DisplayName("the mode of the compression is not compared with the case")
    void theModeIsNotCaseSensitive() {
        assertNull(CaptureService.transactionCompressionProblem("off"), "the mode is not compared with the case");
        assertNull(CaptureService.transactionCompressionProblem(" OFF "), "the mode is trimmed");
    }

    @Test
    @DisplayName("the mode of the compression is read in the numeric form")
    void theModeIsReadInTheNumericForm() {
        // The option is read with "SELECT @@global.binlog_transaction_compression", and the
        // server answers with the number (0 or 1) instead of the name (OFF or ON).
        assertNull(
                CaptureService.transactionCompressionProblem("0"),
                "the source does not compress its transactions (the server answered with the number)");
        assertTrue(
                CaptureService.transactionCompressionProblem("1") != null,
                "the capture does not start with a compressed transaction");
    }

    @Test
    @DisplayName("a source that compresses its transactions does not start")
    void aSourceWithCompressionIsRefused() {
        String problem = CaptureService.transactionCompressionProblem("ON");

        assertTrue(problem != null, "the capture does not start with a compressed transaction");
        assertTrue(problem.contains("ON"), "the reason has to tell the mode of the source: " + problem);
    }

    @Test
    @DisplayName("a mode that is not known does not stop the capture")
    void anUnknownModeIsAccepted() {
        // the source does not answer, or it does not know the variable (a server before 8.0.20
        // does not have it): the check cannot be done. A compressed transaction is not read
        // silently either: the capture is blocked on it.
        assertNull(CaptureService.transactionCompressionProblem(null), "the mode is not known");
        assertNull(CaptureService.transactionCompressionProblem(""), "the mode is not known");
        assertNull(CaptureService.transactionCompressionProblem("  "), "the mode is not known");
    }
}
