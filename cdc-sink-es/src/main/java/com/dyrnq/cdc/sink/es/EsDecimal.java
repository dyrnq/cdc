package com.dyrnq.cdc.sink.es;

import java.util.Locale;

/**
 * How a decimal of the source is carried by the index.
 *
 * <p>Elasticsearch has no number of an arbitrary precision, so a decimal has to be carried by
 * one of the types of the cluster. There are two choices, and the landing takes the one that is
 * asked for:
 *
 * <ul>
 *   <li>{@code scaled-float}: the decimal is a number of Elasticsearch (a {@code scaled_float}),
 *       the digits of the value are kept as long as the scaled value fits in the digits that a
 *       floating point number holds exactly. The value stays a number: it can be summed, sorted
 *       and compared;</li>
 *   <li>{@code string}: the decimal is the text of its digits (a {@code keyword}): not a digit is
 *       ever lost, but the value is not a number any more (no sum, no range).</li>
 * </ul>
 *
 * <p>A value that the type cannot carry is <b>refused</b> by the landing, whatever the choice:
 * a decimal that is written with a loss is a decimal that nobody can trust any more.
 */
public enum EsDecimal {

    /**
     * The decimal is a number of Elasticsearch.
     */
    SCALED_FLOAT("scaled-float"),

    /**
     * The decimal is the text of its digits.
     */
    STRING("string");

    private final String option;

    EsDecimal(String option) {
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
    public static EsDecimal of(String value) {
        String text = value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
        for (EsDecimal decimal : values()) {
            if (decimal.option.equals(text)) {
                return decimal;
            }
        }
        throw new IllegalArgumentException("The option 'decimal-handling' of the Elasticsearch landing is '" + text
                + "', it has to be 'scaled-float' or 'string'");
    }
}
