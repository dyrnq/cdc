package com.dyrnq.cdc.sink.es;

import java.util.Locale;

/**
 * How the name of an index tells two tables of the source apart.
 *
 * <p>The name of an index of Elasticsearch cannot hold an upper case letter, and it cannot hold
 * the characters that the cluster does not accept: the name is put in lower case and the
 * characters that are not allowed are replaced by an underscore. That is <b>not a one to one
 * mapping</b>: the tables {@code T_Order} and {@code t_order} of the same database get the same
 * name, and so do the tables {@code my order} and {@code my_order}.
 *
 * <p>Two tables that share an index share the documents of their rows: the identifier of a
 * document is the key of the row, and the rows of two tables can have the same key. The rows of
 * one of them overwrite the rows of the other one, and the destination ends up with rows the
 * source does not have.
 *
 * <p>There are three choices:
 *
 * <ul>
 *   <li>{@code auto}: the name of the index carries the identity of the table (a digest of the
 *       database and of the table) when the name of the table does not survive the normalization
 *       as it is (an upper case letter, a character that the cluster does not accept). The
 *       tables whose name is already the name of an index keep the index they have, so the
 *       indices that exist keep receiving their rows;</li>
 *   <li>{@code always}: the name of every index carries the identity of its table;</li>
 *   <li>{@code never}: the name of the index is the name of the table, as it was before. Two
 *       tables that share an index are then told apart by the landing, which refuses to write
 *       them (the rows of one of them would overwrite the rows of the other one).</li>
 * </ul>
 */
public enum EsIndexDisambiguation {

    /**
     * The identity of the table is added to the name of the index when the name of the table
     * does not survive the normalization as it is.
     */
    AUTO("auto"),

    /**
     * The identity of the table is added to the name of every index.
     */
    ALWAYS("always"),

    /**
     * The identity of the table is never added to the name of the index.
     */
    NEVER("never");

    private final String option;

    EsIndexDisambiguation(String option) {
        this.option = option;
    }

    /**
     * The name of the choice in the options.
     *
     * @return the name
     */
    public String option() {
        return option;
    }

    /**
     * Reads the choice from the options.
     *
     * @param value the value of the option
     * @return the choice
     * @throws IllegalArgumentException when the value names a choice that does not exist
     */
    public static EsIndexDisambiguation of(String value) {
        String text = value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
        for (EsIndexDisambiguation disambiguation : values()) {
            if (disambiguation.option.equals(text)) {
                return disambiguation;
            }
        }
        throw new IllegalArgumentException("The option 'index-disambiguation' of the Elasticsearch landing is '" + text
                + "', it has to be 'auto', 'always' or 'never'");
    }
}
