package com.dyrnq.cdc.capture.offset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;

/**
 * The offset file of the capture.
 *
 * <p>The file has to be honest: a storage that cannot be read is a failure that an operator has to
 * look at, not an empty storage. An empty storage is the first start of a capture; a broken one
 * that is taken for an empty one makes the capture start at the current position of the source and
 * skip every increment that was written in the meantime - the data is lost without a trace.
 */
class FileOffsetStoreTest {

    /**
     * @param dir the directory of the test
     * @param content the content of the offset file
     * @return the path of the offset file
     * @throws IOException when the file cannot be written
     */
    private static Path write(Path dir, String content) throws IOException {
        Path file = dir.resolve("cdc-offset.json");
        Files.write(file, content.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    @Test
    @DisplayName("a storage without a file has no offset: it is the first start of a capture")
    void aMissingFileHasNoOffset(@TempDir Path dir) {
        FileOffsetStore store =
                new FileOffsetStore(dir.resolve("cdc-offset.json").toString());

        assertNull(store.load(), "an empty storage is not a broken one");
    }

    @Test
    @DisplayName("the offset that was saved is the offset that is read back")
    void theOffsetSurvivesASave(@TempDir Path dir) {
        FileOffsetStore store =
                new FileOffsetStore(dir.resolve("cdc-offset.json").toString());

        store.save(new BinlogOffset("mysql-bin.000003", 1234, "uuid:1-10", 1700000000000L));
        BinlogOffset offset = store.load();

        assertEquals("mysql-bin.000003", offset.getFile());
        assertEquals(1234L, offset.getPosition());
        assertEquals("uuid:1-10", offset.getGtid());
        assertEquals(1700000000000L, offset.getEventTs());
    }

    @Test
    @DisplayName("the write is atomic: no temporary file is left behind")
    void theWriteLeavesNoTemporaryFile(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("cdc-offset.json");
        FileOffsetStore store = new FileOffsetStore(file.toString());

        store.save(new BinlogOffset("mysql-bin.000003", 1234));

        assertTrue(Files.exists(file));
        assertFalse(Files.exists(dir.resolve("cdc-offset.json.tmp")), "the temporary file is renamed, not kept");
    }

    @Test
    @DisplayName("a broken file is a failure, not an empty storage")
    void aBrokenFileIsAFailure(@TempDir Path dir) throws IOException {
        Path file = write(dir, "{ this is not json");
        FileOffsetStore store = new FileOffsetStore(file.toString());

        OffsetStoreCorruptedException e = assertThrows(OffsetStoreCorruptedException.class, store::load);

        assertTrue(e.getMessage().contains("cdc-offset.json"), "the operator has to know which file is broken");
    }

    @Test
    @DisplayName("an empty file is a failure, not an empty storage")
    void anEmptyFileIsAFailure(@TempDir Path dir) throws IOException {
        Path file = write(dir, "");
        FileOffsetStore store = new FileOffsetStore(file.toString());

        assertThrows(OffsetStoreCorruptedException.class, store::load);
    }

    @Test
    @DisplayName("a file that does not hold an offset is a failure")
    void aFileWithoutAnOffsetIsAFailure(@TempDir Path dir) throws IOException {
        Path file = write(dir, "[1, 2, 3]");
        FileOffsetStore store = new FileOffsetStore(file.toString());

        assertThrows(OffsetStoreCorruptedException.class, store::load);
    }

    @Test
    @DisplayName("a file with an invalid offset is a failure")
    void aFileWithAnInvalidOffsetIsAFailure(@TempDir Path dir) throws IOException {
        Path file = write(dir, "{\"file\":\"mysql-bin.000003\",\"position\":0}");
        FileOffsetStore store = new FileOffsetStore(file.toString());

        assertThrows(OffsetStoreCorruptedException.class, store::load);
    }

    @Test
    @DisplayName("a write that fails is not ignored: the publisher has to retry the batch")
    void aFailedWriteIsNotIgnored(@TempDir Path dir) throws IOException {
        // the parent of the offset file is a file: nothing can be written there
        Path blocker = dir.resolve("blocker");
        Files.write(blocker, "not a directory".getBytes(StandardCharsets.UTF_8));
        FileOffsetStore store =
                new FileOffsetStore(blocker.resolve("cdc-offset.json").toString());

        assertThrows(IllegalStateException.class, () -> store.save(new BinlogOffset("mysql-bin.000003", 1234)));
    }
}
