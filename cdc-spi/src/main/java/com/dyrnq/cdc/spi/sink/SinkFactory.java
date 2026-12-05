package com.dyrnq.cdc.spi.sink;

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
 * Registry of the landing implementations: it discovers them with the Java SPI
 * ({@link ServiceLoader}) and creates the one that the configuration asks for.
 *
 * <p>The implementations are read from
 * {@code META-INF/services/com.dyrnq.cdc.spi.sink.SinkProvider}; the shaded jar merges those
 * files, so a jar that is added to the classpath contributes its own entry.
 *
 * <p>The built-in one is {@code log} (it only writes the changes to the log); the others
 * (Elasticsearch, a JDBC database, ...) are add-on jars that are dropped into the {@code lib/}
 * directory of the sink.
 */
public final class SinkFactory {

    private static final Logger LOG = Logger.getLogger(SinkFactory.class.getName());

    private static final Map<String, SinkProvider> PROVIDERS = load();

    private SinkFactory() {}

    /**
     * @return the types of the landing implementations that are on the classpath
     */
    public static Set<String> types() {
        return PROVIDERS.keySet();
    }

    /**
     * Looks up the provider of a type.
     *
     * @param type the type of the landing, e.g. {@code log}
     * @return the provider
     * @throws IllegalArgumentException when no implementation is registered for the type
     */
    public static SinkProvider provider(String type) {
        String key = normalize(type);
        SinkProvider provider = PROVIDERS.get(key);
        if (provider == null) {
            throw new IllegalArgumentException("Unknown sink type '" + type + "', the known ones are: " + types()
                    + ". Only the log is built in: the other ones are add-on jars that have to be"
                    + " put into the lib/ directory of the sink.");
        }
        return provider;
    }

    /**
     * Checks the options of a type of landing, without creating the writer.
     *
     * <p>The check is made before the consumption starts, on the thread that starts it: a wrong
     * configuration has to stop the process, not to leave a sink that consumes nothing behind.
     *
     * @param type    the type of the landing, e.g. {@code log}
     * @param context the context of the landing
     * @throws IllegalArgumentException when no implementation is registered for the type, or when
     *         an option of the landing is missing or wrong
     */
    public static void validate(String type, SinkContext context) {
        provider(type).validate(context);
    }

    /**
     * Creates the writer of a type.
     *
     * @param type    the type of the landing, e.g. {@code log}
     * @param context the context of the landing
     * @return the writer
     * @throws IllegalArgumentException when no implementation is registered for the type
     * @throws IllegalStateException    when the implementation cannot create the writer
     */
    public static SinkWriter createWriter(String type, SinkContext context) {
        SinkProvider provider = provider(type);
        try {
            SinkWriter writer = provider.createWriter(context);
            if (writer == null) {
                throw new IllegalStateException(
                        "The sink provider " + provider.getClass().getName() + " returned no writer");
            }
            return writer;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to create the sink '" + type + "' with "
                            + provider.getClass().getName() + ": " + e.getMessage(),
                    e);
        }
    }

    private static Map<String, SinkProvider> load() {
        Map<String, SinkProvider> map = new LinkedHashMap<>();
        try {
            for (SinkProvider provider : ServiceLoader.load(SinkProvider.class, SinkProvider.class.getClassLoader())) {
                String type = normalize(provider.type());
                SinkProvider previous = map.put(type, provider);
                if (previous != null) {
                    throw new IllegalStateException("Two sink providers claim the type '" + type + "': "
                            + previous.getClass().getName() + " and "
                            + provider.getClass().getName());
                }
            }
        } catch (ServiceConfigurationError e) {
            LOG.log(Level.SEVERE, "A sink provider could not be loaded, it is ignored", e);
        }
        LOG.info("The sinks on the classpath: " + map.keySet());
        return Collections.unmodifiableMap(map);
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
