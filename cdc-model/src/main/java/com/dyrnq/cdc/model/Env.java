package com.dyrnq.cdc.model;

/**
 * Environment marker.
 *
 * <p>It decides the MQ topic naming rule: PROD uses {@code flink.<db>.<table>}, every other
 * environment carries its name in the topic ({@code flink.<env>.<db>.<table>}).
 */
public enum Env {

    /**
     * Test environment: topics look like {@code flink.test.<db>.<table>}.
     */
    TEST,

    /**
     * Production environment: topics look like {@code flink.<db>.<table>}.
     */
    PROD;

    /**
     * Parse an environment name, falling back to {@link #PROD} when it does not match.
     *
     * @param name environment name, case insensitive
     * @return the environment
     */
    public static Env parse(String name) {
        if (name == null || name.isBlank()) {
            return PROD;
        }
        try {
            return Env.valueOf(name.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return PROD;
        }
    }
}
