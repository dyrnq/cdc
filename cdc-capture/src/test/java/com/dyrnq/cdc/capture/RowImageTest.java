package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The row image of the source.
 *
 * <p>The source that does not send the whole row ({@code binlog_row_image=MINIMAL}) does not send
 * the columns that did not change: the value of a column that is not in the image of a row is not
 * known, and the landing writes the row as it is - the columns that are not in the image would be
 * overwritten with NULL. The capture does not start in that case.
 */
class RowImageTest {

    @Test
    @DisplayName("a source that sends the whole row starts")
    void aWholeRowIsAccepted() {
        assertNull(CaptureService.rowImageProblem("FULL"), "the source sends the whole row");
    }

    @Test
    @DisplayName("the mode of the row image is not compared with the case")
    void theModeIsNotCaseSensitive() {
        assertNull(CaptureService.rowImageProblem("full"), "the mode is not compared with the case");
        assertNull(CaptureService.rowImageProblem(" FULL "), "the mode is trimmed");
    }

    @Test
    @DisplayName("a source that does not send the whole row does not start")
    void aPartialRowIsRefused() {
        String problem = CaptureService.rowImageProblem("MINIMAL");

        assertTrue(problem != null, "the capture does not start with a partial row");
        assertTrue(problem.contains("MINIMAL"), "the reason has to tell the mode of the source: " + problem);
    }

    @Test
    @DisplayName("a source that does not send any blob does not start either")
    void aSourceWithoutBlobsIsRefused() {
        String problem = CaptureService.rowImageProblem("NOBLOB");

        assertTrue(problem != null, "the capture does not start with NOBLOB");
        assertTrue(problem.contains("NOBLOB"), "the reason has to tell the mode of the source: " + problem);
    }

    @Test
    @DisplayName("a mode that is not known does not stop the capture")
    void anUnknownModeIsAccepted() {
        // the source does not answer, or it does not know the variable (a server before 5.6):
        // the check cannot be done. The rows are protected anyway: the capture blocks on a row
        // that does not carry the whole image of the row.
        assertNull(CaptureService.rowImageProblem(null), "the mode is not known");
        assertNull(CaptureService.rowImageProblem(""), "the mode is not known");
        assertNull(CaptureService.rowImageProblem("  "), "the mode is not known");
    }
}
