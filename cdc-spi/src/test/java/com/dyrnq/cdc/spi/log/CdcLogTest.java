package com.dyrnq.cdc.spi.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.LogManager;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.logging.StreamHandler;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link CdcLog}.
 */
class CdcLogTest {

    @Test
    @DisplayName("the log of the process is UTF-8, whatever the encoding of the handler was")
    void utf8() {
        Logger root = LogManager.getLogManager().getLogger("");
        List<Handler> before = List.of(root.getHandlers());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        StreamHandler handler = new StreamHandler(bytes, new SimpleFormatter());
        try {
            // a handler that cannot hold the text of a row (the one of a host whose locale is not
            // a UTF-8 one writes it as the question marks of a charset that cannot hold it)
            handler.setEncoding("US-ASCII");
            for (Handler h : before) {
                root.removeHandler(h);
            }
            root.addHandler(handler);

            CdcLog.ensureUtf8();

            assertEquals("UTF-8", handler.getEncoding());

            Logger.getLogger(CdcLogTest.class.getName()).info("row={\"txt\":\"中文\"}");
            handler.flush();

            String written = new String(bytes.toByteArray(), StandardCharsets.UTF_8);
            assertTrue(written.contains("中文"), "the text of the row is not in the log: " + written);
            // the text is not the question mark of a charset that cannot hold it
            assertFalse(written.contains("?"), "the text of the row is lost in the log: " + written);
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            for (Handler h : root.getHandlers()) {
                root.removeHandler(h);
            }
            for (Handler h : before) {
                root.addHandler(h);
            }
        }
    }

    @Test
    @DisplayName("the log of the process keeps its handlers")
    void theHandlers() {
        Logger root = LogManager.getLogManager().getLogger("");
        List<Handler> before = new ArrayList<>(List.of(root.getHandlers()));
        CdcLog.ensureUtf8();
        assertEquals(before.size(), root.getHandlers().length);
    }
}
