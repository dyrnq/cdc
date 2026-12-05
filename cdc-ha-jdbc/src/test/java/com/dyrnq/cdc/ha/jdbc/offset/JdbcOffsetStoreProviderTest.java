package com.dyrnq.cdc.ha.jdbc.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;

/**
 * The options of the JDBC offset storage.
 *
 * <p>The identity of the stream is the key of the row of the offset: two tasks of the same source
 * have two rows, and each of them has its own offset. The identity of the capture
 * ({@code cdc.capture.stream-id}) is the default, and the option {@code source-id} overrides it.
 */
class JdbcOffsetStoreProviderTest {

    private static final String URL = "jdbc:mysql://127.0.0.1:3306/?useSSL=false";

    /**
     * @param sourceId the identity of the capture
     * @param options  the options of the implementation
     * @return the context
     */
    private static OffsetStoreContext context(String sourceId, Map<String, String> options) {
        return new OffsetStoreContext(sourceId, URL, "root", "root", SpiOptions.of(options));
    }

    @Test
    @DisplayName("the identity of the capture is the key of the row of the offset")
    void theIdentityOfTheCaptureIsTheKey() {
        JdbcOffsetStore store = (JdbcOffsetStore) new JdbcOffsetStoreProvider().create(context("orders", Map.of()));

        assertEquals("orders", store.sourceId());
    }

    @Test
    @DisplayName("the source-id option tells two tasks of the same source apart")
    void theSourceIdOptionIsUsed() {
        JdbcOffsetStore first = (JdbcOffsetStore)
                new JdbcOffsetStoreProvider().create(context("orders", Map.of("source-id", "task-a")));
        JdbcOffsetStore second = (JdbcOffsetStore)
                new JdbcOffsetStoreProvider().create(context("orders", Map.of("source-id", "task-b")));

        assertEquals("task-a", first.sourceId());
        assertEquals("task-b", second.sourceId());
    }
}
