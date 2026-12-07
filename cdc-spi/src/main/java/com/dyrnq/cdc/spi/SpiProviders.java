package com.dyrnq.cdc.spi;

import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The discovery of the implementations of the extension points.
 *
 * <p>Every extension point of the project (the message queue, the offset storage, the election of
 * the leader and the landing) is discovered with the Java SPI: the implementation is a jar on the
 * classpath that registers itself in {@code META-INF/services}. The distribution of the release
 * puts <em>all</em> the add-ons into the {@code lib/} directory of the application, so several
 * implementations of the same extension point are on the classpath at the same time - the
 * configuration names the one that is used.
 *
 * <p>A provider that cannot be loaded (a class that is not on the classpath, a constructor that
 * fails) is ignored, and it must not take the other providers with it: the implementations of the
 * other add-ons are still usable.
 */
public final class SpiProviders {

    /**
     * The number of providers that may fail to load in a row before the discovery gives up. It
     * bounds the damage of a provider whose failure repeats itself.
     */
    private static final int MAX_FAILURES = 16;

    private static final Logger LOG = Logger.getLogger(SpiProviders.class.getName());

    private SpiProviders() {}

    /**
     * Loads the providers of an extension point.
     *
     * @param service the contract of the extension point, e.g. {@code MqProvider}
     * @param typeOf  the type of a provider, as it is written in the configuration
     * @param label   the name of the extension point, as it is written in the log
     * @return the providers, by type; the map is unmodifiable
     * @throws IllegalStateException when two providers claim the same type
     */
    public static <T> Map<String, T> load(Class<T> service, Function<T, String> typeOf, String label) {
        Map<String, T> map = new LinkedHashMap<>();
        Iterator<T> providers =
                ServiceLoader.load(service, service.getClassLoader()).iterator();
        int failures = 0;
        while (true) {
            T provider;
            try {
                if (!providers.hasNext()) {
                    break;
                }
                provider = providers.next();
            } catch (ServiceConfigurationError e) {
                // The failure of one provider must not hide the other ones: the iterator of the
                // service loader steps over the provider that failed, so the discovery goes on.
                failures++;
                LOG.log(Level.SEVERE, label + ": a provider could not be loaded, it is ignored", e);
                if (failures > MAX_FAILURES) {
                    LOG.log(Level.SEVERE, label + ": too many providers that cannot be loaded, the rest is ignored");
                    break;
                }
                continue;
            }
            failures = 0;
            String type = normalize(typeOf.apply(provider));
            T previous = map.put(type, provider);
            if (previous != null) {
                throw new IllegalStateException(label + ": two providers claim the type '" + type + "': "
                        + previous.getClass().getName() + " and "
                        + provider.getClass().getName());
            }
        }
        LOG.info("The " + label + " on the classpath: " + map.keySet());
        return Collections.unmodifiableMap(map);
    }

    private static String normalize(String type) {
        return type == null ? "" : type.trim().toLowerCase(Locale.ROOT);
    }
}
