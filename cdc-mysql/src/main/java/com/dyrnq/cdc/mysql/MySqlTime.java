package com.dyrnq.cdc.mysql;

import java.io.Serializable;

/**
 * Exact value of the MySQL {@code TIME} type.
 *
 * <p>Why not {@link java.sql.Time}: the connector deserializes TIME into {@code java.sql.Time},
 * whose semantics are "a point in time" (converting it to a date brings along 1970-01-01),
 * and which internally keeps only milliseconds - a MySQL TIME can be negative
 * ({@code -838:59:59} ~ {@code 838:59:59}) and can carry 6 fractional second digits (fsp=6),
 * so expressing it with {@code java.sql.Time} loses both precision and the sign.
 *
 * <p>This class keeps the original hours/minutes/seconds/micros and the sign;
 * {@link ValueConverter} is responsible for rendering it into the string of the contract.
 */
public final class MySqlTime implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * Hours, 0 ~ 838.
     */
    private final int hours;

    /**
     * Minutes, 0 ~ 59.
     */
    private final int minutes;

    /**
     * Seconds, 0 ~ 59.
     */
    private final int seconds;

    /**
     * Micros, 0 ~ 999999.
     */
    private final int micros;

    /**
     * Whether the value is negative.
     */
    private final boolean negative;

    /**
     * Builds a TIME value.
     *
     * @param negative whether the value is negative
     * @param hours    hours
     * @param minutes  minutes
     * @param seconds  seconds
     * @param micros   micros
     */
    public MySqlTime(boolean negative, int hours, int minutes, int seconds, int micros) {
        this.negative = negative;
        this.hours = hours;
        this.minutes = minutes;
        this.seconds = seconds;
        this.micros = micros;
    }

    /**
     * @return whether the value is negative
     */
    public boolean isNegative() {
        return negative;
    }

    /**
     * @return hours
     */
    public int getHours() {
        return hours;
    }

    /**
     * @return minutes
     */
    public int getMinutes() {
        return minutes;
    }

    /**
     * @return seconds
     */
    public int getSeconds() {
        return seconds;
    }

    /**
     * @return micros
     */
    public int getMicros() {
        return micros;
    }

    /**
     * Signed total number of microseconds.
     *
     * @return total number of microseconds
     */
    public long toMicros() {
        long total =
                (long) hours * 3_600_000_000L + (long) minutes * 60_000_000L + (long) seconds * 1_000_000L + micros;
        return negative ? -total : total;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MySqlTime)) {
            return false;
        }
        MySqlTime other = (MySqlTime) o;
        return negative == other.negative
                && hours == other.hours
                && minutes == other.minutes
                && seconds == other.seconds
                && micros == other.micros;
    }

    @Override
    public int hashCode() {
        int result = hours;
        result = 31 * result + minutes;
        result = 31 * result + seconds;
        result = 31 * result + micros;
        result = 31 * result + (negative ? 1 : 0);
        return result;
    }

    @Override
    public String toString() {
        return (negative ? "-" : "") + String.format("%02d:%02d:%02d.%06d", hours, minutes, seconds, micros);
    }
}
