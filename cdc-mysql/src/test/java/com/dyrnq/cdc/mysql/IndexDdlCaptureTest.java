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
import com.dyrnq.cdc.model.OpType;

/**
 * The DDL of an index is published with the table it belongs to.
 *
 * <p>The table of an index is not named right after the keyword ({@code CREATE TABLE ...}), it is
 * named after the {@code ON} of the statement. When the table is lost, the DDL is published as a
 * DDL of the database: the filters of the tables do not apply to it any more, and the landing
 * cannot rewrite the name of the table - it applies the statement of the source as it is, which
 * fails on a destination that names its tables differently.
 *
 * <p>The test needs a real MySQL: it is skipped automatically when the local MySQL is unavailable.
 */
class IndexDdlCaptureTest {

    private static final String HOST = "127.0.0.1";

    private static final int PORT = 3306;

    private static final String USER = "root";

    private static final String PASSWORD = "root";

    private static final String DB = "cdc_index_ddl";

    private static final String TABLE = "t_index_ddl";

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
    @DisplayName("the DDL of an index is published with its table")
    void theDdlOfAnIndexCarriesItsTable() throws Exception {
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
                    for (CdcRecord record : recs) {
                        if (record.getOp() == OpType.DDL
                                && record.getDdl() != null
                                && record.getDdl().contains("INDEX")) {
                            latch.countDown();
                        }
                    }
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
                // the session is in the database: the DDL that names no table used to be
                // published with the database of the session and an empty table
                st.execute("USE " + DB);
                st.execute("CREATE TABLE " + DB + "." + TABLE + " (id INT NOT NULL, a INT, PRIMARY KEY(id))");
                st.execute("CREATE INDEX idx_a ON " + DB + "." + TABLE + " (a)");
            }

            assertTrue(
                    latch.await(30, TimeUnit.SECONDS),
                    "no DDL of an index arrived, the capture is blocked: " + source.blocked());
            assertFalse(source.blocked(), "the capture is blocked on the DDL of an index");

            CdcRecord ddl = records.stream()
                    .filter(r -> r.getOp() == OpType.DDL
                            && r.getDdl() != null
                            && r.getDdl().contains("INDEX"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no DDL of an index in " + records));
            assertEquals(TABLE, ddl.getTable(), "the DDL of an index is published with its table");
            assertEquals(DB, ddl.getDb(), "the DDL of an index is published with its database");
        } finally {
            source.stop();
        }
    }
}
