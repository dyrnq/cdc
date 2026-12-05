package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.CdcRecord;

/**
 * A date that is not a date of the calendar does not stop the capture.
 *
 * <p>MySQL accepts a date that the calendar does not know (the 30th of February for instance) when
 * the {@code sql_mode} of the session holds {@code ALLOW_INVALID_DATES}, and it writes that value
 * in the binlog. The capture must not refuse it: an event that cannot be read stops the capture
 * (the connection is cut and the transaction is read again), so one such row would stop the
 * capture of the whole source for ever.
 *
 * <p>The value is published as it is - as the text of the date - so that the destination decides
 * what to do with it (a database that refuses it says so, and the landing policy of the sink
 * applies).
 *
 * <p>The test needs a real MySQL: it is skipped automatically when the local MySQL is unavailable.
 */
class InvalidDateCaptureTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 3306;

    private static final String USER = "root";

    private static final String PASSWORD = "root";

    private static final String DB = "cdc_invalid_date";

    private static final String TABLE = "t_invalid_date";

    private static Connection admin;

    @BeforeAll
    static void setUp() {
        try {
            admin = DriverManager.getConnection(
                    "jdbc:mysql://" + HOST + ":" + PORT + "/?useSSL=false&allowPublicKeyRetrieval=true",
                    USER,
                    PASSWORD);
        } catch (SQLException e) {
            admin = null;
            return;
        }
        try (Statement st = admin.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + DB);
            st.execute("CREATE DATABASE " + DB);
            st.execute("USE " + DB);
            st.execute("CREATE TABLE " + TABLE + " ("
                    + "id INT NOT NULL, "
                    + "d DATE NULL, "
                    + "dt DATETIME(3) NULL, "
                    + "PRIMARY KEY(id)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
        } catch (SQLException e) {
            admin = null;
        }
    }

    @AfterAll
    static void tearDown() {
        if (admin == null) {
            return;
        }
        try (Statement st = admin.createStatement()) {
            st.execute("DROP DATABASE IF EXISTS " + DB);
        } catch (SQLException e) {
            // the test does not care about the cleanup
        }
        admin = null;
    }

    @Test
    @DisplayName("a date that is not a date of the calendar is published and the capture goes on")
    void theCapturePublishesADateThatIsNotOfTheCalendar() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        String file;
        long position;
        try (Statement st = admin.createStatement();
                ResultSet rs = st.executeQuery("SHOW MASTER STATUS")) {
            rs.next();
            file = rs.getString("File");
            position = rs.getLong("Position");
        }

        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setHost(HOST);
        config.setPort(PORT);
        config.setUsername(USER);
        config.setPassword(PASSWORD);
        config.setBinlogFilename(file);
        config.setBinlogPosition(position);
        config.setIncludeDatabases(Set.of(DB));

        TableSchemaCache cache = new TableSchemaCache(
                "jdbc:mysql://" + HOST + ":" + PORT + "/" + DB + "?useSSL=false&allowPublicKeyRetrieval=true",
                USER,
                PASSWORD);

        CountDownLatch latch = new CountDownLatch(1);
        List<CdcRecord> records = new CopyOnWriteArrayList<>();
        MySqlBinlogSource source = new MySqlBinlogSource(
                config,
                cache,
                recs -> {
                    records.addAll(recs);
                    latch.countDown();
                },
                new MySqlBinlogSource.StateListener() {
                    @Override
                    public void onConnected() {}

                    @Override
                    public void onDisconnected(Throwable cause) {}
                });
        try {
            source.start();
            Thread.sleep(2000L);
            try (Statement st = admin.createStatement()) {
                // MySQL accepts the value only when the sql_mode of the session allows it
                st.execute("SET SESSION sql_mode='ALLOW_INVALID_DATES'");
                st.execute("INSERT INTO " + DB + "." + TABLE + " VALUES (1, '2024-02-30', '2024-02-30 12:34:56.123')");
            }

            assertTrue(
                    latch.await(30, TimeUnit.SECONDS),
                    "no record arrived, the capture is blocked: " + source.blocked());
            assertFalse(source.blocked(), "the capture is blocked on a date that is not of the calendar");

            CdcRecord record = records.get(0);
            assertEquals("2024-02-30", record.getRow().get("d"), "the date is published as it is");
            assertEquals(
                    "2024-02-30T12:34:56.123000Z",
                    record.getRow().get("dt"),
                    "the date and the fraction are published as they are");
        } finally {
            source.stop();
        }
    }
}
