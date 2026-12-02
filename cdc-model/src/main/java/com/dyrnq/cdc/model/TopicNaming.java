package com.dyrnq.cdc.model;

import java.util.Locale;

/**
 * MQ topic naming rule.
 *
 * <p>The rule is part of the wire contract, it must not change:
 * <ul>
 *     <li>PROD: {@code flink.<db>.<table>}</li>
 *     <li>others: {@code flink.<env>.<db>.<table>}</li>
 * </ul>
 */
public final class TopicNaming {

    /**
     * Fixed topic prefix.
     */
    public static final String PREFIX = "flink";

    private TopicNaming() {}

    /**
     * Build a topic name.
     *
     * @param env   environment
     * @param db    database name
     * @param table table name
     * @return topic name
     */
    public static String topic(Env env, String db, String table) {
        if (env == Env.PROD) {
            return String.format("%s.%s.%s", PREFIX, db, table);
        }
        return String.format("%s.%s.%s.%s", PREFIX, env.name().toLowerCase(Locale.ROOT), db, table);
    }

    /**
     * Build a topic name from an environment name.
     *
     * @param envName environment name, case insensitive; unrecognized values fall back to {@link Env#PROD}
     * @param db      database name
     * @param table   table name
     * @return topic name
     */
    public static String topicOf(String envName, String db, String table) {
        return topic(Env.parse(envName), db, table);
    }

    /**
     * Build the topic for a database-level DDL.
     *
     * <p>Statements such as {@code CREATE DATABASE} / {@code DROP DATABASE} have no
     * target table, so they must not land on a table topic - that would pollute the
     * data stream of that table.
     *
     * @param env environment
     * @param db  database name; {@code ddl} is used as a placeholder when empty
     * @return topic name
     */
    public static String ddlTopic(Env env, String db) {
        String dbPart = db == null || db.isEmpty() ? "ddl" : db;
        if (env == Env.PROD) {
            return String.format("%s.%s.ddl", PREFIX, dbPart);
        }
        return String.format("%s.%s.%s.ddl", PREFIX, env.name().toLowerCase(Locale.ROOT), dbPart);
    }
}
