package com.dyrnq.cdc.mysql;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.github.shyiko.mysql.binlog.network.ServerException;

/**
 * The failure that says that the binlog file of the position is not on the source any more.
 *
 * <p>The source purges its binlog files, and the file of the position is then not in the index of
 * the files any more: the server says so with the errors 1236 and 1237 of MySQL. The capture
 * cannot read the position, and it must not reconnect for ever without saying why.
 */
class PurgedBinlogTest {

    @Test
    @DisplayName("the error of the server that says the file is gone is recognized")
    void theErrorOfTheServerIsRecognized() {
        IOException e =
                new ServerException("Could not find first log file name in binary log index file", 1236, "HY000");

        assertTrue(MySqlBinlogSource.isPurgedBinlog(e), "the file of the position has been purged");
    }

    @Test
    @DisplayName("the error of the server that says the last file is gone is recognized")
    void theErrorOfTheLastFileIsRecognized() {
        IOException e =
                new ServerException("Could not find the last log file name in binary log index file", 1237, "HY000");

        assertTrue(MySqlBinlogSource.isPurgedBinlog(e), "the file of the position has been purged");
    }

    @Test
    @DisplayName("a failure that does not name the file is not a purged binlog")
    void aFailureThatDoesNotNameTheFileIsNotAPurgedBinlog() {
        assertFalse(MySqlBinlogSource.isPurgedBinlog(new IOException("Connection reset")));
        assertFalse(MySqlBinlogSource.isPurgedBinlog(new ServerException("Access denied", 1045, "28000")));
        assertFalse(MySqlBinlogSource.isPurgedBinlog(new IOException()));
    }

    @Test
    @DisplayName("a failure that wraps the one of the server is recognized too")
    void aWrappedFailureIsRecognized() {
        IOException wrapped = new IOException(
                "the binlog stream is broken",
                new ServerException("Could not find first log file name in binary log index file", 1236, "HY000"));

        assertTrue(MySqlBinlogSource.isPurgedBinlog(wrapped), "the file of the position has been purged");
    }

    @Test
    @DisplayName("the answer about a replica with the same server_id is not a purge")
    void theAnswerAboutAnotherReplicaIsNotAPurge() {
        // The source says the same error (1236) when it closes the connection of a replica
        // because another replica with the same server_id has connected. Nothing is purged
        // then, and a capture that stops itself loses the stream for good.
        IOException e = new ServerException(
                "A replica with the same server_uuid/server_id as this replica has connected to the source;"
                        + " the first event 'binlog.000003' at 4, the last event read from './binlog.000003' at 1234,"
                        + " the last byte read from './binlog.000003' at 1234.",
                1236,
                "HY000");

        assertFalse(MySqlBinlogSource.isPurgedBinlog(e), "nothing has been purged");
        assertTrue(MySqlBinlogSource.isDuplicateReplica(e.getMessage()), "the answer is about the replica");
    }

    @Test
    @DisplayName("the answer about another replica is recognized when it is wrapped")
    void theWrappedAnswerAboutAnotherReplicaIsRecognized() {
        IOException wrapped = new IOException(
                "the binlog stream is broken",
                new ServerException(
                        "A replica with the same server_uuid/server_id as this replica has connected to the source;"
                                + " the first event 'binlog.000003' at 4, the last event read from './binlog.000003' at 1234,"
                                + " the last byte read from './binlog.000003' at 1234.",
                        1236,
                        "HY000"));

        assertFalse(MySqlBinlogSource.isPurgedBinlog(wrapped), "nothing has been purged");
    }

    @Test
    @DisplayName("the answer about a purge is not the answer about another replica")
    void theAnswerAboutAPurgeIsNotTheAnswerAboutAnotherReplica() {
        assertFalse(
                MySqlBinlogSource.isDuplicateReplica("Could not find first log file name in binary log index file"));
        assertFalse(MySqlBinlogSource.isDuplicateReplica("Access denied"));
        assertFalse(MySqlBinlogSource.isDuplicateReplica(null));
    }
}
