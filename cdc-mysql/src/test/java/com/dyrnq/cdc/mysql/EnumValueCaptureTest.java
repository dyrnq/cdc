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
 * The value of an ENUM / SET reaches the destination as it is.
 *
 * <p>An ENUM holds an index in the binlog (a SET holds a bit mask), so the capture has to
 * translate that index back into the text of the candidate value. The candidate values are read
 * from the source, and MySQL keeps the leading space of a candidate value: the value of
 * {@code ENUM(' new ')} is {@code " new"}, and the value that reaches the destination has to be
 * that one - a destination that holds {@code "new"} holds another value than the source.
 *
 * <p>The test needs a real MySQL: it is skipped automatically when the local MySQL is unavailable.
 */
class EnumValueCaptureTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 3306;

    private static final String USER = "root";

    private static final String PASSWORD = "root";

    private static final String DB = "cdc_enum_value";

    private static final String TABLE = "t_enum_value";

    /**
     * A table whose ENUM holds the characters that MySQL escapes in the {@code COLUMN_TYPE}.
     */
    private static final String ESCAPE_TABLE = "t_enum_escape";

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
                    + "e ENUM(' new ','paid') NOT NULL, "
                    + "s SET(' x ','y') NULL, "
                    + "PRIMARY KEY(id)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
            // the candidate values hold the characters that MySQL escapes in the COLUMN_TYPE:
            // a line feed and a carriage return
            st.execute("CREATE TABLE " + ESCAPE_TABLE + " ("
                    + "id INT NOT NULL, "
                    + "e ENUM('line1\\nline2','cr\\rhere') NOT NULL, "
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
    @DisplayName("the value of an ENUM is published with the space that the source holds")
    void theCapturePublishesTheValueOfTheCandidate() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = capture("INSERT INTO " + DB + "." + TABLE + " VALUES (1, ' new ', ' x ')");

        CdcRecord record = records.get(0);
        assertEquals(" new", record.getRow().get("e"), "the value of the ENUM is published as it is");
        assertEquals(" x", record.getRow().get("s"), "the value of the SET is published as it is");
    }

    @Test
    @DisplayName("the value of an ENUM that holds a control character is published as it is")
    void theCapturePublishesTheValueOfACandidateWithAControlCharacter() throws Exception {
        Assumptions.assumeTrue(admin != null, "the local MySQL is unavailable, skipping");

        List<CdcRecord> records = capture("INSERT INTO " + DB + "." + ESCAPE_TABLE + " VALUES (1, 'line1\\nline2')");

        CdcRecord record = records.get(0);
        assertEquals(
                "line1\nline2", record.getRow().get("e"), "the control character of the ENUM is published as it is");
    }

    /**
     * Captures the records of the insert that follows.
     *
     * @param insert the insert to run once the capture runs
     * @return the records that arrived
     * @throws Exception when the capture does not deliver anything
     */
    private List<CdcRecord> capture(String insert) throws Exception {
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
                st.execute(insert);
            }

            assertTrue(
                    latch.await(30, TimeUnit.SECONDS),
                    "no record arrived, the capture is blocked: " + source.blocked());
            assertFalse(source.blocked(), "the capture is blocked on the value of an ENUM");

            return records;
        } finally {
            source.stop();
        }
    }
}
