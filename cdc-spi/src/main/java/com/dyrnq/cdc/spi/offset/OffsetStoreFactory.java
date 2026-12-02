package com.dyrnq.cdc.spi.offset;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Registry of the offset storages: it discovers the implementations with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.offset.OffsetStoreProvider}; the shaded jar merges
 * those files, so a jar that is added to the classpath contributes its own entry.
 */
public final class OffsetStoreFactory {

    private static final Logger LOG = Logger.getLogger(OffsetStoreFactory.class.getName());

    private static final Map<String, OffsetStoreProvider> PROVIDERS = load();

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

    private static Map<String, OffsetStoreProvider> load() {
        Map<String, OffsetStoreProvider> map = new LinkedHashMap<>();
        try {
            for (OffsetStoreProvider provider :
                    ServiceLoader.load(OffsetStoreProvider.class, OffsetStoreProvider.class.getClassLoader())) {
                String type = normalize(provider.type());
                OffsetStoreProvider previous = map.put(type, provider);
                if (previous != null) {
                    throw new IllegalStateException("Two offset store providers claim the type '" + type + "': "
                            + previous.getClass().getName() + " and "
                            + provider.getClass().getName());
                }
            }
        } catch (ServiceConfigurationError e) {
            LOG.log(Level.SEVERE, "An offset store provider could not be loaded, it is ignored", e);
        }
        LOG.info("The offset stores on the classpath: " + map.keySet());
        return Collections.unmodifiableMap(map);
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
