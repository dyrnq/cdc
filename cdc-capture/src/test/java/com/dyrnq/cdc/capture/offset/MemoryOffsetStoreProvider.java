package com.dyrnq.cdc.capture.offset;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import com.dyrnq.cdc.model.BinlogOffset;
import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreProvider;

/**
 * A shared offset storage in memory, keyed by the identity of the stream.
 *
 * <p>It behaves like the shared storages ({@code jdbc}, {@code redis}, {@code zookeeper}): every
 * instance of it sees the same offset, and the offset of one stream is not the offset of another
 * one. The instances share a static map, and the key of the map is the identity of the stream that
 * the context carries.
 *
 * <p>It is registered with the Java SPI in the test resources, so that a test can create it
 * through the factory, the way the capture does.
 */
public class MemoryOffsetStoreProvider implements OffsetStoreProvider {

    /**
     * The type of the storage in the configuration.
     */
    public static final String TYPE = "memory";

    private static final Map<String, BinlogOffset> OFFSETS = new ConcurrentHashMap<>();

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OffsetStore create(OffsetStoreContext context) {
        return new MemoryOffsetStore(context.sourceId());
    }

    /**
     * Empties the storage (the tests share it).
     */
    public static void clear() {
        OFFSETS.clear();
    }

    /**
     * The offset that is stored for a stream.
     *
     * @param streamId the identity of the stream
     * @return the offset, or {@code null} when the stream has none
     */
    public static BinlogOffset offsetOf(String streamId) {
        return OFFSETS.get(streamId);
    }

    /**
     * The storage of one stream.
     */
    public static class MemoryOffsetStore implements OffsetStore {

        private final String streamId;

        public MemoryOffsetStore(String streamId) {
            this.streamId = streamId;
        }

        @Override
        public BinlogOffset load() {
            return OFFSETS.get(streamId);
        }

        @Override
        public void save(BinlogOffset offset) {
            if (offset != null) {
                OFFSETS.put(streamId, offset);
            }
        }

        @Override
        public long beginTerm() {
            return 0L;
        }

        @Override
        public String type() {
            return TYPE;
        }

        @Override
        public boolean shared() {
            return true;
        }
    }
}
