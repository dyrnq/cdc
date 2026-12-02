package com.dyrnq.cdc.capture.offset;

import com.dyrnq.cdc.spi.offset.OffsetStore;
import com.dyrnq.cdc.spi.offset.OffsetStoreContext;
import com.dyrnq.cdc.spi.offset.OffsetStoreProvider;

/**
 * Provider of the local file offset storage.
 *
 * <p>Options:
 * <ul>
 *     <li>{@code path} — the path of the offset file (default {@code ./data/cdc-offset.json})</li>
 * </ul>
 */
public class FileOffsetStoreProvider implements OffsetStoreProvider {

    /**
     * The type of the storage in the configuration.
     */
    public static final String TYPE = "file";

    /**
     * The default path of the offset file.
     */
    public static final String DEFAULT_PATH = "./data/cdc-offset.json";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public OffsetStore create(OffsetStoreContext context) {
        String path = context.options().getAny(DEFAULT_PATH, "path", "file");
        return new FileOffsetStore(path);
    }
}
