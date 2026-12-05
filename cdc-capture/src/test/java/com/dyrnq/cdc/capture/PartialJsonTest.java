package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The JSON columns that the source writes as a difference.
 *
 * <p>The source that runs with {@code binlog_row_value_options=PARTIAL_JSON} writes the UPDATE as
 * the "partial" event of the binlog (the type 39), and a JSON column of it can carry the difference
 * between the old and the new document instead of the document itself. The capture reads that
 * event, but a row whose JSON column carries a difference cannot be decoded, so the capture blocks
 * on that row (the row is not lost, it is read again).
 *
 * <p>The operator has to know it: the check of the source is done when the capture starts.
 */
class PartialJsonTest {

    @Test
    @DisplayName("a source that writes the documents in full is not warned about")
    void aSourceWithFullDocumentsIsAccepted() {
        assertNull(CaptureService.partialJsonProblem(""), "the option is off: the documents are written in full");
    }

    @Test
    @DisplayName("a source that writes the JSON columns as a difference is warned about")
    void aSourceWithDifferencesIsReported() {
        String problem = CaptureService.partialJsonProblem("PARTIAL_JSON");

        assertTrue(problem != null, "the operator has to know that the source writes differences");
        assertTrue(problem.contains("PARTIAL_JSON"), "the reason has to tell the option of the source: " + problem);
    }

    @Test
    @DisplayName("the value of the option is trimmed")
    void theValueIsTrimmed() {
        String problem = CaptureService.partialJsonProblem("  PARTIAL_JSON  ");

        assertTrue(problem != null, "the operator has to know that the source writes differences");
        assertTrue(problem.contains("PARTIAL_JSON"), "the reason has to tell the option of the source: " + problem);
    }

    @Test
    @DisplayName("an option that is not known does not stop the capture")
    void anUnknownOptionIsAccepted() {
        // the source does not answer, or it does not know the variable (a server before 8.0.21):
        // the check cannot be done
        assertNull(CaptureService.partialJsonProblem(null), "the option is not known");
        assertNull(CaptureService.partialJsonProblem("  "), "the option is not known");
    }
}
