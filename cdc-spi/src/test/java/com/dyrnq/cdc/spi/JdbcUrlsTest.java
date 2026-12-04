package com.dyrnq.cdc.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Unit tests of {@link JdbcUrls}, the timeouts of the JDBC connections.
 *
 * <p>The driver of MySQL waits for the answer of the server for ever when the timeouts are not
 * set: a capture whose source does not answer waits with it, and the thread that waits is stuck
 * for good.
 */
class JdbcUrlsTest {

    @Test
    @DisplayName("the timeouts are added when the URL does not have them")
    void addsTheTimeouts() {
        String url = JdbcUrls.withTimeouts("jdbc:mysql://127.0.0.1:3306/app");

        assertTrue(url.startsWith("jdbc:mysql://127.0.0.1:3306/app?"), url);
        assertTrue(url.contains("connectTimeout=" + JdbcUrls.DEFAULT_CONNECT_TIMEOUT_MS), url);
        assertTrue(url.contains("socketTimeout=" + JdbcUrls.DEFAULT_SOCKET_TIMEOUT_MS), url);
    }

    @Test
    @DisplayName("the parameters of the URL are kept")
    void keepsTheParameters() {
        String url = JdbcUrls.withTimeouts("jdbc:mysql://127.0.0.1:3306/app?useSSL=false");

        assertTrue(url.contains("useSSL=false"), url);
        assertTrue(url.contains("&connectTimeout="), url);
        assertTrue(url.contains("&socketTimeout="), url);
    }

    @Test
    @DisplayName("a timeout of the configuration is not overridden")
    void keepsTheTimeoutOfTheConfiguration() {
        String url = JdbcUrls.withTimeouts("jdbc:mysql://127.0.0.1:3306/app?connectTimeout=1234");

        assertTrue(url.contains("connectTimeout=1234"), url);
        assertTrue(url.contains("socketTimeout=" + JdbcUrls.DEFAULT_SOCKET_TIMEOUT_MS), url);
    }

    @Test
    @DisplayName("a URL that has both timeouts is left alone")
    void leavesTheCompleteUrlAlone() {
        String source = "jdbc:mysql://127.0.0.1:3306/app?connectTimeout=1234&socketTimeout=5678";

        assertEquals(source, JdbcUrls.withTimeouts(source));
    }

    @Test
    @DisplayName("the timeouts of PostgreSQL are counted in seconds")
    void countsTheTimeoutsOfPostgreSqlInSeconds() {
        String url = JdbcUrls.withTimeouts("jdbc:postgresql://127.0.0.1:5432/app");

        assertTrue(url.contains("connectTimeout=5"), url);
        assertTrue(url.contains("socketTimeout=10"), url);
    }

    @Test
    @DisplayName("an URL that is not there is left alone")
    void leavesAnEmptyUrlAlone() {
        assertNull(JdbcUrls.withTimeouts(null));
        assertEquals("", JdbcUrls.withTimeouts(""));
    }
}
