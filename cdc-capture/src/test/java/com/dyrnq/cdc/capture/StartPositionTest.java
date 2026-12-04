package com.dyrnq.cdc.capture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.mysql.MySqlSourceConfig;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;

/**
 * The position a capture starts from.
 *
 * <p>The GTID mode is the interesting one: the configured set is the position of the <b>first</b>
 * start, and the offset storage carries the position the capture has reached. The two are merged,
 * otherwise a restart would ask the server for everything that is not in the configured set — the
 * whole history since it would be replayed on every restart.
 */
class StartPositionTest {

    /**
     * @param gtidSet the configured GTID set, {@code null} for the file/pos mode
     * @return the source configuration
     */
    private static MySqlSourceConfig config(String gtidSet) {
        MySqlSourceConfig config = new MySqlSourceConfig();
        config.setGtidSet(gtidSet);
        return config;
    }

    /**
     * @param file     the binlog file
     * @param position the position
     * @param gtid     the GTID set
     * @return the offset of the storage
     */
    private static BinlogOffset stored(String file, long position, String gtid) {
        BinlogOffset offset = new BinlogOffset(file, position, gtid, 0L);
        return offset;
    }

    @Test
    @DisplayName("the GTID mode without a stored offset starts from the configured set")
    void gtidModeWithoutStoredOffset() {
        MySqlSourceConfig config = config("uuid:1-10");

        String description = CaptureService.resolveStartPosition(config, null);

        assertEquals("GTID uuid:1-10", description);
        assertEquals("uuid:1-10", config.getGtidSet());
    }

    @Test
    @DisplayName("the GTID mode resumes from the union of the configured set and the stored one")
    void gtidModeResumesFromTheUnion() {
        MySqlSourceConfig config = config("uuid:1-10");

        String description = CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, "uuid:1-20"));

        assertEquals("uuid:1-20", config.getGtidSet(), "the capture continues where it stopped");
        assertEquals("GTID uuid:1-20 (resume)", description);
    }

    @Test
    @DisplayName("the union keeps the GTIDs of the other servers apart")
    void gtidModeKeepsTheUuidsApart() {
        MySqlSourceConfig config = config("uuid-a:1-10");

        CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, "uuid-b:1-5"));

        assertEquals("uuid-a:1-10,uuid-b:1-5", config.getGtidSet());
    }

    @Test
    @DisplayName("a configured set that is ahead of the stored one wins: the operator skips ahead")
    void theConfiguredSetWinsWhenItIsAhead() {
        MySqlSourceConfig config = config("uuid:1-100");

        CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, "uuid:1-50"));

        assertEquals("uuid:1-100", config.getGtidSet());
    }

    @Test
    @DisplayName("the GTID mode wins over the binlog file of the configuration")
    void gtidModeWinsOverTheFile() {
        MySqlSourceConfig config = config("uuid:1-10");
        config.setBinlogFilename("binlog.000003");
        config.setBinlogPosition(4);

        CaptureService.resolveStartPosition(config, null);

        assertEquals("uuid:1-10", config.getGtidSet());
    }

    @Test
    @DisplayName("the binlog file of the configuration wins over the stored offset")
    void theConfiguredFileWinsOverTheStoredOffset() {
        MySqlSourceConfig config = config(null);
        config.setBinlogFilename("binlog.000003");
        config.setBinlogPosition(4);

        String description = CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, ""));

        assertEquals("binlog.000003:4", description);
        assertEquals("binlog.000003", config.getBinlogFilename());
        assertEquals(4L, config.getBinlogPosition());
    }

    @Test
    @DisplayName("without a configuration the stored offset is resumed")
    void resumesFromTheStoredOffset() {
        MySqlSourceConfig config = config(null);

        String description = CaptureService.resolveStartPosition(config, stored("binlog.000004", 25969, ""));

        assertEquals("binlog.000004:25969 (resume)", description);
        assertEquals("binlog.000004", config.getBinlogFilename());
        assertEquals(25969L, config.getBinlogPosition());
    }

    @Test
    @DisplayName("a stored GTID set does not switch the mode: the mode follows the configuration")
    void theStoredGtidSetDoesNotSwitchTheMode() {
        MySqlSourceConfig config = config(null);

        String description = CaptureService.resolveStartPosition(config, stored("binlog.000004", 25969, "uuid:1-20"));

        assertNull(config.getGtidSet(), "the GTID mode would ask the server for the whole history again");
        assertEquals("binlog.000004:25969 (resume)", description);
        assertEquals("binlog.000004", config.getBinlogFilename());
        assertEquals(25969L, config.getBinlogPosition());
    }

    @Test
    @DisplayName("the position of the source is read with the statement that it knows")
    void thePositionIsReadWithTheNewStatement() {
        BinlogOffset offset = CaptureService.readCurrentOffset(
                sql -> "SHOW BINARY LOG STATUS".equals(sql) ? new BinlogOffset("binlog.000009", 4711L) : null);

        assertEquals("binlog.000009", offset.getFile());
        assertEquals(4711L, offset.getPosition());
    }

    @Test
    @DisplayName("a source that does not know the new statement is asked the old one")
    void theOldStatementIsTheFallback() {
        BinlogOffset offset = CaptureService.readCurrentOffset(sql -> {
            if ("SHOW BINARY LOG STATUS".equals(sql)) {
                throw new SQLException("You have an error in your SQL syntax", "42000", 1064);
            }
            return new BinlogOffset("binlog.000004", 195L);
        });

        assertEquals("binlog.000004", offset.getFile());
        assertEquals(195L, offset.getPosition());
    }

    @Test
    @DisplayName("a source that knows neither statement has no position")
    void aSourceThatKnowsNoStatementHasNoPosition() {
        BinlogOffset offset = CaptureService.readCurrentOffset(sql -> {
            throw new SQLException("You have an error in your SQL syntax", "42000", 1064);
        });

        assertNull(offset, "the capture asks the server for the oldest binlog file instead");
    }

    @Test
    @DisplayName("a source that fails for another reason has no position either")
    void aFailingSourceHasNoPosition() {
        BinlogOffset offset = CaptureService.readCurrentOffset(sql -> {
            throw new SQLException("Access denied", "28000", 1045);
        });

        assertNull(offset);
    }

    @Test
    @DisplayName("without a configuration and without a stored offset there is no decision")
    void noDecision() {
        MySqlSourceConfig config = config(null);

        assertNull(CaptureService.resolveStartPosition(config, null), "the caller asks the server");
    }

    @Test
    @DisplayName("a malformed set does not become an empty set")
    void aMalformedSetIsNotAnEmptySet() {
        MySqlSourceConfig config = config("not-a-gtid");

        String description = CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, ""));

        assertEquals("not-a-gtid", config.getGtidSet(), "an empty set would ask the server for everything");
        assertEquals("GTID not-a-gtid", description);
    }

    @Test
    @DisplayName("two malformed sets are merged into something that is not empty either")
    void twoMalformedSetsAreNotEmpty() {
        MySqlSourceConfig config = config("not-a-gtid");

        CaptureService.resolveStartPosition(config, stored("binlog.000004", 100, "also-not"));

        assertFalse(config.getGtidSet().isBlank(), "an empty set would ask the server for everything");
    }

    @Test
    @DisplayName("a corrupted offset storage stops the capture by default")
    void aCorruptedOffsetStopsTheCapture() {
        MySqlSourceConfig config = config(null);

        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> CaptureService.applyCorruptPolicy(
                        CaptureConfig.OffsetCorruptPolicy.FAIL,
                        "the offset file is corrupted: /data/cdc-offset.json",
                        config,
                        () -> new BinlogOffset("mysql-bin.000001", 4L)));

        assertTrue(e.getMessage().contains("offset-corrupt-policy"), "the operator has to know what to do");
        assertTrue(e.getMessage().contains("the offset file is corrupted"), "the operator has to know what is broken");
    }

    @Test
    @DisplayName("a storage that holds a broken offset stops the startup instead of starting at the current position")
    void aBrokenOffsetStopsTheStartup() {
        MySqlSourceConfig sourceConfig = config(null);
        CaptureConfig captureConfig = new CaptureConfig();

        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> CaptureService.decideFromStorage(
                        new RecordingOffsetStore(new ArrayList<>(), true, false),
                        captureConfig.effectiveOffsetCorruptPolicy(),
                        sourceConfig,
                        () -> new BinlogOffset("mysql-bin.000001", 4L)));

        assertTrue(e.getMessage().contains("offset-corrupt-policy"), "the operator has to know what to do");
        assertNull(sourceConfig.getBinlogFilename(), "the capture did not start at a position of the source");
    }

    @Test
    @DisplayName("a shared storage that holds a broken offset stops the startup, whatever the policy is")
    void aSharedBrokenOffsetStopsTheStartup() {
        MySqlSourceConfig sourceConfig = config(null);

        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> CaptureService.decideFromStorage(
                        new RecordingOffsetStore(new ArrayList<>(), true, true),
                        CaptureConfig.OffsetCorruptPolicy.EARLIEST,
                        sourceConfig,
                        () -> new BinlogOffset("mysql-bin.000001", 4L)));

        assertTrue(e.getMessage().contains("offset storage of the group is corrupted"), e.getMessage());
        assertTrue(e.getMessage().contains("Repair the offset storage"), "the operator has to know what to do");
        assertNull(sourceConfig.getBinlogFilename(), "the capture did not start at a position of the source");
    }

    @Test
    @DisplayName("the policy 'earliest' decides the position of a broken offset")
    void theEarliestPolicyDecidesThePositionOfABrokenOffset() {
        MySqlSourceConfig sourceConfig = config(null);

        CaptureService.OffsetDecision decision = CaptureService.decideFromStorage(
                new RecordingOffsetStore(new ArrayList<>(), true, false),
                CaptureConfig.OffsetCorruptPolicy.EARLIEST,
                sourceConfig,
                () -> new BinlogOffset("mysql-bin.000001", 4L));

        assertEquals("mysql-bin.000001", sourceConfig.getBinlogFilename());
        assertEquals(4L, sourceConfig.getBinlogPosition());
        assertNotNull(decision.description());
        assertNull(decision.saved(), "a broken offset cannot be resumed from");
    }

    @Test
    @DisplayName("the policy 'latest' goes on at the current position of the source")
    void theLatestPolicyGoesOnAtTheCurrentPosition() {
        MySqlSourceConfig sourceConfig = config(null);

        CaptureService.OffsetDecision decision = CaptureService.decideFromStorage(
                new RecordingOffsetStore(new ArrayList<>(), true, false),
                CaptureConfig.OffsetCorruptPolicy.LATEST,
                sourceConfig,
                () -> new BinlogOffset("mysql-bin.000001", 4L));

        assertNull(decision.saved(), "there is no offset to resume from");
        assertNull(decision.description(), "the resolution continues: the source is asked for its current position");
        assertNull(sourceConfig.getBinlogFilename());
    }

    @Test
    @DisplayName("the offset is read before the term of the leadership is started")
    void theOffsetIsReadBeforeTheTermStarts() {
        List<String> calls = new ArrayList<>();
        OffsetStore store = new RecordingOffsetStore(calls, false, true);

        CaptureService.startTerm(store, store::load);

        assertEquals(List.of("load", "beginTerm"), calls, "a term would write over a broken offset");
    }

    @Test
    @DisplayName("the policy 'earliest' starts at the oldest binlog file of the source")
    void theEarliestPolicyStartsAtTheOldestFile() {
        MySqlSourceConfig config = config("uuid:1-10");

        String description = CaptureService.applyCorruptPolicy(
                CaptureConfig.OffsetCorruptPolicy.EARLIEST, "the offset file is corrupted", config, () -> {
                    return new BinlogOffset("mysql-bin.000001", 4L);
                });

        assertEquals("mysql-bin.000001", config.getBinlogFilename());
        assertEquals(4L, config.getBinlogPosition());
        assertNull(config.getGtidSet(), "the GTID set would decide the position otherwise");
        assertTrue(description.startsWith("mysql-bin.000001:4"), description);
    }

    @Test
    @DisplayName("the policy 'earliest' fails when the source cannot tell its oldest file")
    void theEarliestPolicyFailsWithoutTheOldestFile() {
        MySqlSourceConfig config = config(null);

        assertThrows(
                IllegalStateException.class,
                () -> CaptureService.applyCorruptPolicy(
                        CaptureConfig.OffsetCorruptPolicy.EARLIEST, "the offset file is corrupted", config, () -> {
                            return null;
                        }));
    }

    @Test
    @DisplayName("the policy 'latest' continues at the current position of the source")
    void theLatestPolicyContinues() {
        MySqlSourceConfig config = config(null);

        String description = CaptureService.applyCorruptPolicy(
                CaptureConfig.OffsetCorruptPolicy.LATEST, "the offset file is corrupted", config, () -> {
                    return new BinlogOffset("mysql-bin.000001", 4L);
                });

        assertNull(description, "the resolution continues: the current position of the source is asked");
        assertNull(config.getBinlogFilename());
    }

    @Test
    @DisplayName("an unknown policy is the safe one: the capture does not start")
    void anUnknownPolicyIsTheSafeOne() {
        assertEquals(CaptureConfig.OffsetCorruptPolicy.FAIL, CaptureConfig.OffsetCorruptPolicy.parse("whatever"));
        assertEquals(CaptureConfig.OffsetCorruptPolicy.FAIL, CaptureConfig.OffsetCorruptPolicy.parse(""));
        assertEquals(CaptureConfig.OffsetCorruptPolicy.FAIL, CaptureConfig.OffsetCorruptPolicy.parse(null));
        assertEquals(CaptureConfig.OffsetCorruptPolicy.EARLIEST, CaptureConfig.OffsetCorruptPolicy.parse("earliest"));
        assertEquals(CaptureConfig.OffsetCorruptPolicy.LATEST, CaptureConfig.OffsetCorruptPolicy.parse("Latest"));
    }

    @Test
    @DisplayName("a position that is on the source is not purged")
    void aPositionThatIsOnTheSourceIsNotPurged() {
        List<CaptureService.BinlogFile> files = List.of(
                new CaptureService.BinlogFile("binlog.000003", 1000L),
                new CaptureService.BinlogFile("binlog.000004", 2000L));

        assertNull(CaptureService.missingPosition(files, "binlog.000004", 1500L), "the position is on the source");
        assertNull(CaptureService.missingPosition(files, "binlog.000004", 2000L), "the end of the file is a position");
    }

    @Test
    @DisplayName("a file that is not on the source any more has been purged")
    void aFileThatIsNotOnTheSourceHasBeenPurged() {
        List<CaptureService.BinlogFile> files = List.of(new CaptureService.BinlogFile("binlog.000004", 2000L));

        String reason = CaptureService.missingPosition(files, "binlog.000003", 1500L);

        assertTrue(reason != null && reason.contains("purged"), "the operator has to know that the file is gone");
        assertTrue(reason.contains("binlog.000004"), "the operator has to know what the source still has");
    }

    @Test
    @DisplayName("a position past the end of the file is not a position of that file")
    void aPositionPastTheEndOfTheFileIsNotAPositionOfIt() {
        List<CaptureService.BinlogFile> files = List.of(new CaptureService.BinlogFile("binlog.000004", 2000L));

        String reason = CaptureService.missingPosition(files, "binlog.000004", 2500L);

        assertTrue(reason != null && reason.contains("past the end"), "the operator has to know what is wrong");
    }

    @Test
    @DisplayName("a file that the source still has is not purged")
    void aFileThatTheSourceStillHasIsNotPurged() {
        List<CaptureService.BinlogFile> files = List.of(
                new CaptureService.BinlogFile("binlog.000003", 1000L),
                new CaptureService.BinlogFile("binlog.000004", 2000L));

        // The source refuses a file with the same error (1236) when it closes the connection of
        // a replica because another replica with the same server_id has connected: the capture
        // asks the source, and the source says that the file is still there.
        assertNull(CaptureService.purgedPosition(files, "binlog.000003"), "the file is still on the source");
        assertNull(CaptureService.purgedPosition(files, "binlog.000004"), "the file is still on the source");
    }

    @Test
    @DisplayName("a file that the source does not have any more is purged")
    void aFileThatTheSourceDoesNotHaveIsPurged() {
        List<CaptureService.BinlogFile> files = List.of(new CaptureService.BinlogFile("binlog.000004", 2000L));

        String reason = CaptureService.purgedPosition(files, "binlog.000003");

        assertTrue(reason != null && reason.contains("purged"), "the operator has to know that the file is gone");
    }

    @Test
    @DisplayName("a purged binlog stops the capture by default")
    void aPurgedBinlogStopsTheCapture() {
        MySqlSourceConfig config = config(null);
        config.setBinlogFilename("binlog.000003");
        config.setBinlogPosition(1500L);

        IllegalStateException e = assertThrows(
                PurgedBinlogException.class,
                () -> CaptureService.applyPurgedPolicy(
                        CaptureConfig.PurgedBinlogPolicy.FAIL,
                        "binlog.000003",
                        1500L,
                        "the binlog file 'binlog.000003' is not on the source any more, it has been purged",
                        config,
                        () -> new BinlogOffset("binlog.000004", 4L),
                        () -> new BinlogOffset("binlog.000004", 900L)));

        assertTrue(e.getMessage().contains("purged-binlog-policy"), "the operator has to know what to do");
        assertTrue(e.getMessage().contains("has been purged"), "the operator has to know what is wrong");
    }

    @Test
    @DisplayName("the policy 'earliest' starts at the oldest binlog file of the source")
    void theEarliestPolicyStartsAtTheOldestFileOfTheSource() {
        MySqlSourceConfig config = config(null);
        config.setBinlogFilename("binlog.000003");
        config.setBinlogPosition(1500L);

        String description = CaptureService.applyPurgedPolicy(
                CaptureConfig.PurgedBinlogPolicy.EARLIEST,
                "binlog.000003",
                1500L,
                "the binlog file 'binlog.000003' is not on the source any more, it has been purged",
                config,
                () -> new BinlogOffset("binlog.000004", 4L),
                () -> new BinlogOffset("binlog.000004", 900L));

        assertEquals("binlog.000004", config.getBinlogFilename());
        assertEquals(4L, config.getBinlogPosition());
        assertTrue(description.startsWith("binlog.000004:4"), description);
    }

    @Test
    @DisplayName("the policy 'earliest' of a purged binlog fails when the source cannot tell its oldest file")
    void theEarliestPolicyOfAPurgedBinlogFailsWithoutTheOldestFile() {
        MySqlSourceConfig config = config(null);

        assertThrows(
                IllegalStateException.class,
                () -> CaptureService.applyPurgedPolicy(
                        CaptureConfig.PurgedBinlogPolicy.EARLIEST,
                        "binlog.000003",
                        1500L,
                        "it has been purged",
                        config,
                        () -> null,
                        () -> new BinlogOffset("binlog.000004", 900L)));
    }

    @Test
    @DisplayName("the policy 'latest' starts at the current position of the source")
    void theLatestPolicyStartsAtTheCurrentPosition() {
        MySqlSourceConfig config = config(null);
        config.setBinlogFilename("binlog.000003");
        config.setBinlogPosition(1500L);

        String description = CaptureService.applyPurgedPolicy(
                CaptureConfig.PurgedBinlogPolicy.LATEST,
                "binlog.000003",
                1500L,
                "it has been purged",
                config,
                () -> new BinlogOffset("binlog.000004", 4L),
                () -> new BinlogOffset("binlog.000004", 900L));

        assertEquals("binlog.000004", config.getBinlogFilename());
        assertEquals(900L, config.getBinlogPosition());
        assertTrue(description.startsWith("binlog.000004:900"), description);
    }

    @Test
    @DisplayName("the policy 'latest' continues when the source does not tell its current position")
    void theLatestPolicyContinuesWithoutACurrentPosition() {
        MySqlSourceConfig config = config(null);

        String description = CaptureService.applyPurgedPolicy(
                CaptureConfig.PurgedBinlogPolicy.LATEST,
                "binlog.000003",
                1500L,
                "it has been purged",
                config,
                () -> new BinlogOffset("binlog.000004", 4L),
                () -> null);

        assertNull(description, "the resolution continues: the source is asked for its current position");
    }

    @Test
    @DisplayName("an unknown policy of a purged binlog is the safe one")
    void anUnknownPurgedPolicyIsTheSafeOne() {
        assertEquals(CaptureConfig.PurgedBinlogPolicy.FAIL, CaptureConfig.PurgedBinlogPolicy.parse("whatever"));
        assertEquals(CaptureConfig.PurgedBinlogPolicy.FAIL, CaptureConfig.PurgedBinlogPolicy.parse(""));
        assertEquals(CaptureConfig.PurgedBinlogPolicy.FAIL, CaptureConfig.PurgedBinlogPolicy.parse(null));
        assertEquals(CaptureConfig.PurgedBinlogPolicy.EARLIEST, CaptureConfig.PurgedBinlogPolicy.parse("earliest"));
        assertEquals(CaptureConfig.PurgedBinlogPolicy.LATEST, CaptureConfig.PurgedBinlogPolicy.parse("Latest"));
    }

    @Test
    @DisplayName("the connection that checks the start position is bounded")
    void theCheckOfTheStartPositionIsBounded() {
        MySqlSourceConfig config = config(null);

        String url = CaptureService.sourceJdbcUrl(config);

        assertTrue(url.contains("connectTimeout="), url);
        assertTrue(url.contains("socketTimeout="), url);
    }

    @Test
    @DisplayName("the timeout of the configuration is not overridden")
    void theTimeoutOfTheConfigurationIsKept() {
        MySqlSourceConfig config = config(null);
        config.setJdbcParams("useSSL=false&connectTimeout=1234");

        String url = CaptureService.sourceJdbcUrl(config);

        assertTrue(url.contains("connectTimeout=1234"), url);
        assertFalse(url.contains("connectTimeout=5000"), url);
        assertTrue(url.contains("socketTimeout="), url);
    }

    @Test
    @DisplayName("the check of the start position works without any parameter")
    void theCheckOfTheStartPositionWorksWithoutParameters() {
        MySqlSourceConfig config = config(null);
        config.setJdbcParams("");

        String url = CaptureService.sourceJdbcUrl(config);

        assertTrue(url.startsWith("jdbc:mysql://"), url);
        assertTrue(url.contains("?connectTimeout="), url);
        assertTrue(url.contains("&socketTimeout="), url);
    }

    /**
     * A storage that records what the capture does with it.
     *
     * <p>It can also hold an offset that cannot be used: the capture is told about it instead of
     * reading an empty storage. It can be shared (the offset of a group of replicas) or not (the
     * offset of a single process).
     */
    private static final class RecordingOffsetStore implements OffsetStore {

        private final List<String> calls;

        private final boolean broken;

        private final boolean shared;

        private RecordingOffsetStore(List<String> calls, boolean broken, boolean shared) {
            this.calls = calls;
            this.broken = broken;
            this.shared = shared;
        }

        @Override
        public BinlogOffset load() {
            calls.add("load");
            if (broken) {
                throw new OffsetStoreCorruptedException("the offset of the source cannot be used");
            }
            return null;
        }

        @Override
        public void save(BinlogOffset offset) {
            calls.add("save");
        }

        @Override
        public long beginTerm() {
            calls.add("beginTerm");
            return 1L;
        }

        @Override
        public String type() {
            return "test";
        }

        @Override
        public boolean shared() {
            return shared;
        }
    }
}
