package com.dyrnq.cdc.capture.offset;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreCorruptedException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Local persistence of the consumed offset.
 *
 * <p>File content (JSON):
 * <pre>{@code {"file":"mysql-bin.000003","position":1234,"gtid":"","eventTs":1700000000000,"updatedAt":1700000000123}}</pre>
 *
 * <p><b>The write must be atomic</b>: write a temporary file first and then rename it — if the
 * process is killed halfway through, it is the temporary file that is left behind, the offset file
 * itself is either the old one or the new one. A rename is atomic within a single file system.
 *
 * <p><b>The write must be durable</b>: an atomic rename is not enough, the content of the
 * temporary file has to be on the disk before the file is renamed (a rename that reaches the disk
 * before the content does leaves a file that holds nothing after a crash), and the rename itself
 * has to be on the disk of the directory before the save returns (otherwise the old name comes
 * back after a power loss). A crash or a power loss therefore leaves the old offset or the new one
 * on the disk — never a file that holds nothing and never the old offset after the new one was
 * saved.
 *
 * <p><b>A write that fails is not ignored</b>: the storage throws, like the shared ones do, so that
 * the publisher retries the batch. The offset does not move past a batch that was not persisted,
 * and the process does not carry on with an offset that is not on the disk.
 *
 * <p><b>A file that cannot be read stops the capture</b>: an empty or a broken file is not an empty
 * storage (that is the first start of a capture), it is a failure. The storage throws
 * {@link OffsetStoreCorruptedException} and the policy of a corrupted offset decides what happens
 * (the capture stops by default). Starting at the current position of the source instead would
 * skip everything that was written in the meantime, and the data would be lost without a trace.
 *
 * <p><b>Not shared</b>: the file belongs to one process / one pod. It fits the single instance
 * deployment; for a failover a shared storage has to be used instead (the {@code jdbc} or the
 * {@code zookeeper} backend of the {@code cdc-ha-*} modules, a standby that takes over has to see
 * the offset of the leader it replaces).
 */
public class FileOffsetStore implements OffsetStore {

    private static final Logger LOG = Logger.getLogger(FileOffsetStore.class.getName());

    private final Path file;

    private final Path tempFile;

    private final ObjectMapper mapper = new ObjectMapper();

    public FileOffsetStore(String path) {
        this.file = Paths.get(path).toAbsolutePath();
        this.tempFile = this.file.resolveSibling(this.file.getFileName() + ".tmp");
    }

    /**
     * Reads the offset.
     *
     * <p>A missing file is an empty storage (the first start of a capture), a file that cannot be
     * read is a failure: the storage throws, so that the capture does not start at the current
     * position of the source and skip the increments that were written in the meantime.
     *
     * @return the offset, or {@code null} when there is no file
     * @throws OffsetStoreCorruptedException when the file exists but cannot be read
     */
    @Override
    public BinlogOffset load() {
        if (!Files.isRegularFile(file)) {
            return null;
        }
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (IOException e) {
            throw new OffsetStoreCorruptedException("the offset file cannot be read: " + file, e);
        }
        if (bytes.length == 0) {
            throw new OffsetStoreCorruptedException("the offset file is empty: " + file);
        }
        JsonNode node;
        try {
            node = mapper.readTree(new String(bytes, StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException e) {
            throw new OffsetStoreCorruptedException("the offset file is corrupted: " + file, e);
        }
        if (node == null || !node.isObject()) {
            throw new OffsetStoreCorruptedException("the offset file does not hold an offset: " + file);
        }
        String name = node.path("file").asText(null);
        long position = node.path("position").asLong(0L);
        if (name == null || name.isBlank() || position <= 0) {
            throw new OffsetStoreCorruptedException("the offset file does not hold a valid offset: " + file);
        }
        BinlogOffset offset = new BinlogOffset(name, position);
        offset.setGtid(node.path("gtid").asText(""));
        offset.setEventTs(node.path("eventTs").asLong(0L));
        return offset;
    }

    /**
     * Saves the offset (atomic and durable write).
     *
     * <p>The content of the temporary file is written to the disk before the file is renamed, and
     * the rename is written to the disk of the directory before the save returns: a crash or a
     * power loss leaves the old offset or the new one on the disk.
     *
     * @param offset the offset; {@code null} means ignore
     * @throws IllegalStateException when the offset cannot be written: the publisher retries the
     *         batch then, and the offset does not move past a batch that is not on the disk
     */
    @Override
    public void save(BinlogOffset offset) {
        if (offset == null || !offset.isValid()) {
            return;
        }
        ObjectNode node = mapper.createObjectNode();
        node.put("file", offset.getFile());
        node.put("position", offset.getPosition());
        node.put("gtid", offset.getGtid() == null ? "" : offset.getGtid());
        node.put("eventTs", offset.getEventTs());
        node.put("updatedAt", System.currentTimeMillis());
        try {
            Path parent = file.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            write(tempFile, mapper.writeValueAsBytes(node));
            // The content has to be on the disk before the file is renamed: a rename that reaches
            // the disk first leaves a file that holds nothing after a crash.
            syncFile(tempFile);
            move(tempFile, file);
            // The rename has to be on the disk of the directory too, or the old name comes back
            // after a power loss.
            syncDirectory(parent);
        } catch (IOException e) {
            throw new IllegalStateException("failed to save the offset: " + file, e);
        }
    }

    /**
     * Writes the content of the temporary file.
     *
     * @param path  the file
     * @param bytes the content
     * @throws IOException when the file cannot be written
     */
    void write(Path path, byte[] bytes) throws IOException {
        Files.write(path, bytes);
    }

    /**
     * Writes the content of the file to the disk.
     *
     * @param path the file
     * @throws IOException when the file cannot be written to the disk
     */
    void syncFile(Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    /**
     * Renames the temporary file.
     *
     * @param source the temporary file
     * @param target the offset file
     * @throws IOException when the file cannot be renamed
     */
    void move(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            // Very few file systems do not support an atomic rename, fall back to a plain replace
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /**
     * Writes the name of the file to the disk of the directory.
     *
     * <p>The directory cannot always be synced: Windows does not allow it, and a file system that
     * does not support it refuses the call. The failure is logged and the save goes on - the
     * content of the offset is on the disk all the same, only the name of the file could come back
     * after a power loss.
     *
     * @param directory the directory of the offset file
     */
    void syncDirectory(Path directory) {
        if (directory == null) {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.FINE, "the directory cannot be synced: " + directory, e);
        }
    }

    /**
     * A local file has no fencing token: only one process is supposed to write it.
     *
     * @return always 0
     */
    @Override
    public long beginTerm() {
        return 0L;
    }

    @Override
    public String type() {
        return "file";
    }

    /**
     * @return the offset file path
     */
    public Path path() {
        return file;
    }
}
