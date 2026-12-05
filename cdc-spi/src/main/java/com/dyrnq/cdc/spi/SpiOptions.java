package com.dyrnq.cdc.spi;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * The options of an SPI implementation: a free form map of strings that comes from the
 * configuration.
 *
 * <p>The capture reads them from the configuration namespace of the implementation, e.g.
 * {@code cdc.capture.offset-options.*} for the offset storage and
 * {@code cdc.capture.ha.options.*} for the leader election. The keys are handed over
 * <b>verbatim</b> (kebab case included), so the name of an option in the configuration is the name
 * of the key in the code.
 *
 * <p>The name of an option is written with the dashes, and the <b>camel case spelling of it is
 * the same option</b>: an option that is named {@code max-poll-records} is read under the name
 * {@code maxPollRecords} too. The name with the dashes wins when both are set.
 *
 * <p>The keys are the contract of an implementation: an implementation has to document the options
 * it understands. The ones that are not understood are ignored, so that a configuration can carry
 * the options of several implementations at the same time.
 */
public final class SpiOptions {

    private final Map<String, String> values;

    private SpiOptions(Map<String, String> values) {
        this.values = values;
    }

    /**
     * Reads a namespace of the configuration as a map of options.
     *
     * <p>The keys are read <b>raw</b>: the name of an option in the configuration is the name of
     * the key in the code (the kebab case is preserved and the deeper keys are not nested).
     * A configuration system that camel-cases the keys on its own would break that contract, so
     * the raw entries of the properties are used.
     *
     * <p>Every implementation only reads the keys it knows; the ones it does not know are
     * ignored, so a single configuration can carry the options of several implementations.
     *
     * @param properties the configuration
     * @param prefix     the prefix of the namespace, e.g. {@code cdc.capture.mq.options}
     * @return the options of the namespace; never {@code null}
     */
    public static SpiOptions namespace(Properties properties, String prefix) {
        Map<String, String> out = new LinkedHashMap<>();
        if (properties == null || prefix == null || prefix.isBlank()) {
            return of(out);
        }
        String head = prefix.endsWith(".") ? prefix : prefix + ".";
        // Properties extends Hashtable, so the keys and the values are objects
        properties.forEach((key, value) -> {
            if (key instanceof String name && name.startsWith(head) && name.length() > head.length()) {
                out.put(name.substring(head.length()), value == null ? "" : value.toString());
            }
        });
        return of(out);
    }

    /**
     * Wraps a map of options.
     *
     * @param values the options; {@code null} is treated as "no options"
     * @return the options
     */
    public static SpiOptions of(Map<String, String> values) {
        if (values == null || values.isEmpty()) {
            return new SpiOptions(Collections.emptyMap());
        }
        return new SpiOptions(Collections.unmodifiableMap(new LinkedHashMap<>(values)));
    }

    /**
     * @return the options as an unmodifiable map
     */
    public Map<String, String> asMap() {
        return values;
    }

    /**
     * Reads an option.
     *
     * <p>The camel case spelling of the name is read as well: an option that is named
     * {@code max-poll-records} is read under the name {@code maxPollRecords} too. The name with
     * the dashes wins when both are set.
     *
     * @param key the name of the option
     * @return the value, or {@code null} when the option is not set
     */
    public String get(String key) {
        return value(key);
    }

    /**
     * Reads an option.
     *
     * @param key          the name of the option
     * @param defaultValue the value to use when the option is not set
     * @return the value
     */
    public String get(String key, String defaultValue) {
        String value = value(key);
        return value == null ? defaultValue : value;
    }

    /**
     * Reads an option that may be spelled in more than one way (e.g. {@code auto-create} and
     * {@code autoCreate}).
     *
     * @param defaultValue the value to use when none of the options is set
     * @param keys         the names of the options, in the order of precedence
     * @return the value
     */
    public String getAny(String defaultValue, String... keys) {
        for (String key : keys) {
            String value = value(key);
            if (value != null) {
                return value;
            }
        }
        return defaultValue;
    }

    /**
     * Reads a boolean option.
     *
     * @param key          the name of the option
     * @param defaultValue the value to use when the option is not set
     * @return the value
     */
    public boolean getBoolean(String key, boolean defaultValue) {
        String value = value(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        return "true".equalsIgnoreCase(value.trim())
                || "1".equals(value.trim())
                || "yes".equalsIgnoreCase(value.trim())
                || "on".equalsIgnoreCase(value.trim());
    }

    /**
     * Reads an integer option.
     *
     * @param key          the name of the option
     * @param defaultValue the value to use when the option is not set
     * @return the value
     * @throws IllegalArgumentException when the option is set but is not a number
     */
    public int getInt(String key, int defaultValue) {
        String value = value(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("The option '" + key + "' is not a number: " + value, e);
        }
    }

    /**
     * Reads a long option.
     *
     * @param key          the name of the option
     * @param defaultValue the value to use when the option is not set
     * @return the value
     * @throws IllegalArgumentException when the option is set but is not a number
     */
    public long getLong(String key, long defaultValue) {
        String value = value(key);
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("The option '" + key + "' is not a number: " + value, e);
        }
    }

    /**
     * @param key the name of the option
     * @return whether the option is set
     */
    public boolean has(String key) {
        return value(key) != null;
    }

    /**
     * The value of an option: the name as it is, and the camel case spelling of it.
     *
     * <p>The name with the dashes is the name of the option, and the camel case spelling of it
     * is the same option: a configuration that writes {@code maxPollRecords} configures the
     * option {@code max-poll-records}. The name with the dashes wins when both are set.
     *
     * @param key the name of the option
     * @return the value, or {@code null} when the option is not set
     */
    private String value(String key) {
        if (key == null) {
            return null;
        }
        String value = values.get(key);
        if (value != null) {
            return value;
        }
        String camel = camelCase(key);
        if (camel.equals(key)) {
            return null;
        }
        return values.get(camel);
    }

    /**
     * The camel case spelling of the name of an option.
     *
     * @param key the name of the option
     * @return the name in camel case
     */
    public static String camelCase(String key) {
        if (key == null || key.indexOf('-') < 0) {
            return key;
        }
        StringBuilder sb = new StringBuilder(key.length());
        boolean upper = false;
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c == '-') {
                upper = true;
                continue;
            }
            sb.append(upper ? Character.toUpperCase(c) : c);
            upper = false;
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return values.toString();
    }
}
