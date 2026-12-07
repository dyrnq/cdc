package com.dyrnq.cdc.spi.offset;

import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import com.dyrnq.cdc.spi.SpiProviders;

/**
 * Registry of the offset storages: it discovers the implementations with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.offset.OffsetStoreProvider}; the shaded jar merges
 * those files, so a jar that is added to the classpath contributes its own entry.
 */
public final class OffsetStoreFactory {

    private static final Map<String, OffsetStoreProvider> PROVIDERS =
            SpiProviders.load(OffsetStoreProvider.class, OffsetStoreProvider::type, "offset stores");

    private OffsetStoreFactory() {}

    /**
     * @return the types of the offset storages that are on the classpath
     */
    public static Set<String> types() {
        return PROVIDERS.keySet();
    }

    /**
     * Looks up the provider of a type.
     *
     * @param type the type of the storage, e.g. {@code jdbc}
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static OffsetStoreProvider provider(String type) {
        String key = normalize(type);
        OffsetStoreProvider provider = PROVIDERS.get(key);
        if (provider == null) {
            throw new IllegalArgumentException("Unknown offset store type '" + type + "', the known ones are: "
                    + types() + ". Only the file storage is built in: the shared ones are add-on jars that"
                    + " have to be put into the lib/ directory of the capture.");
        }
        return provider;
    }

    /**
     * Creates the offset storage of a type.
     *
     * @param type    the type of the storage, e.g. {@code jdbc}
     * @param context the context of the capture job
     * @return the storage
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the storage
     */
    public static OffsetStore create(String type, OffsetStoreContext context) {
        OffsetStoreProvider provider = provider(type);
        try {
            OffsetStore store = provider.create(context);
            if (store == null) {
                throw new IllegalStateException(
                        "The offset store provider " + provider.getClass().getName() + " returned nothing");
            }
            return store;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to create the offset store '" + type + "' with "
                            + provider.getClass().getName() + ": " + e.getMessage(),
                    e);
        }
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
