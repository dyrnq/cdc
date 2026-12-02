package com.dyrnq.cdc.capture.offset;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetStore;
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
 * process is killed halfway through, a half-written JSON file is left behind that cannot be parsed
 * on the next start, which is equivalent to starting over (no data is lost, but the whole binlog
 * is replayed). A rename is atomic within a single file system.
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
     * @return the offset, or {@code null} when the file is missing or corrupted
     */
    @Override
    public BinlogOffset load() {
        if (!Files.isRegularFile(file)) {
            return null;
        }
        try {
            byte[] bytes = Files.readAllBytes(file);
            if (bytes.length == 0) {
                return null;
            }
            JsonNode node = mapper.readTree(new String(bytes, StandardCharsets.UTF_8));
            String name = node.path("file").asText(null);
            long position = node.path("position").asLong(0L);
            if (name == null || name.isBlank() || position <= 0) {
                return null;
            }
            BinlogOffset offset = new BinlogOffset(name, position);
            offset.setGtid(node.path("gtid").asText(""));
            offset.setEventTs(node.path("eventTs").asLong(0L));
            return offset;
        } catch (IOException | RuntimeException e) {
            LOG.log(Level.WARNING, "Offset file is corrupted, ignoring it: " + file, e);
            return null;
        }
    }

    /**
     * Saves the offset (atomic write).
     *
     * @param offset the offset; {@code null} means ignore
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
            Files.write(tempFile, mapper.writeValueAsBytes(node));
            try {
                Files.move(tempFile, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                // Very few file systems do not support an atomic rename, fall back to a plain replace
                Files.move(tempFile, file, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            LOG.log(Level.WARNING, "Failed to save the offset: " + file, e);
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
