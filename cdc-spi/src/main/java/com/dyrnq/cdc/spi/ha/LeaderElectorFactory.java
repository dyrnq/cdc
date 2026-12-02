package com.dyrnq.cdc.spi.ha;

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
 * Registry of the leader elections: it discovers the implementations with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.ha.LeaderElectorProvider}; the shaded jar merges those
 * files, so a jar that is added to the classpath contributes its own entry.
 */
public final class LeaderElectorFactory {

    private static final Logger LOG = Logger.getLogger(LeaderElectorFactory.class.getName());

    private static final Map<String, LeaderElectorProvider> PROVIDERS = load();

    private LeaderElectorFactory() {}

    /**
     * @return the types of the leader elections that are on the classpath
     */
    public static Set<String> types() {
        return PROVIDERS.keySet();
    }

    /**
     * Looks up the provider of a type.
     *
     * @param type the type of the election, e.g. {@code jdbc}
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static LeaderElectorProvider provider(String type) {
        String key = normalize(type);
        LeaderElectorProvider provider = PROVIDERS.get(key);
        if (provider == null) {
            throw new IllegalArgumentException("Unknown leader elector type '" + type + "', the known ones are: "
                    + types() + ". The elections are not built in: they are add-on jars that have to be put"
                    + " into the lib/ directory of the capture.");
        }
        return provider;
    }

    /**
     * Creates the leader election of a type.
     *
     * @param type    the type of the election, e.g. {@code jdbc}
     * @param context the context of the capture job
     * @return the election
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the election
     */
    public static LeaderElector create(String type, LeaderElectorContext context) {
        LeaderElectorProvider provider = provider(type);
        try {
            LeaderElector elector = provider.create(context);
            if (elector == null) {
                throw new IllegalStateException(
                        "The leader elector provider " + provider.getClass().getName() + " returned nothing");
            }
            return elector;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to create the leader elector '" + type + "' with "
                            + provider.getClass().getName() + ": " + e.getMessage(),
                    e);
        }
    }

    private static Map<String, LeaderElectorProvider> load() {
        Map<String, LeaderElectorProvider> map = new LinkedHashMap<>();
        try {
            for (LeaderElectorProvider provider :
                    ServiceLoader.load(LeaderElectorProvider.class, LeaderElectorProvider.class.getClassLoader())) {
                String type = normalize(provider.type());
                LeaderElectorProvider previous = map.put(type, provider);
                if (previous != null) {
                    throw new IllegalStateException("Two leader elector providers claim the type '" + type + "': "
                            + previous.getClass().getName() + " and "
                            + provider.getClass().getName());
                }
            }
        } catch (ServiceConfigurationError e) {
            LOG.log(Level.SEVERE, "A leader elector provider could not be loaded, it is ignored", e);
        }
        LOG.info("The leader electors on the classpath: " + map.keySet());
        return Collections.unmodifiableMap(map);
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
