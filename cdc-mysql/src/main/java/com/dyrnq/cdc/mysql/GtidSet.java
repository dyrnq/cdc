package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The set of the GTIDs that have been executed, in the format of MySQL.
 *
 * <p>A GTID looks like {@code 3e11fa47-71ca-11e1-9e33-c80aa9429562:42}: the uuid of the server and
 * the sequence number of the transaction. The set merges the sequence numbers of the same uuid into
 * intervals ({@code uuid:1-42}), so that it stays short even after a long run.
 *
 * <p>MySQL 8.4 tags a transaction with {@code SET GTID_NEXT='AUTOMATIC:tag'}: the GTID of such a
 * transaction looks like {@code uuid:tag:42}. Every tag has its own sequence numbers, so the
 * transactions of a tag are counted apart from the transactions without a tag: the set keeps the
 * tags, otherwise the transaction 42 of the tag {@code tag} would be taken for the transaction 42
 * without a tag (the server would send the tagged one again after a reconnect, and the untagged
 * one would be lost).
 *
 * <p>This is the format that the {@code COM_BINLOG_DUMP_GTID} command expects: the server then
 * sends the transactions whose GTID is <b>not</b> in the set. It is therefore the position of the
 * GTID mode: a single GTID is not enough (the server would send everything else again), the whole
 * set is.
 */
public class GtidSet {

    /**
     * The longest tag of MySQL.
     */
    private static final int MAX_TAG_LENGTH = 32;

    /**
     * The intervals of the sequence numbers, per uuid and per tag.
     *
     * <p>The list is kept sorted and the intervals are merged, so there is normally one interval
     * per uuid and per tag. The tag of the transactions without a tag is the empty string.
     */
    private final Map<String, Map<String, List<long[]>>> byUuid = new LinkedHashMap<>();

    /**
     * Adds a GTID ({@code uuid:42}), a tagged GTID ({@code uuid:tag:42}) or a whole set
     * ({@code uuid:1-42,other:7}) to the set.
     *
     * <p>A value that cannot be parsed is ignored: a malformed GTID must not break the capture.
     *
     * @param gtidSet the GTID or the set
     */
    public void add(String gtidSet) {
        if (gtidSet == null || gtidSet.isBlank()) {
            return;
        }
        for (String part : gtidSet.split(",")) {
            String entry = part.trim();
            if (entry.isEmpty()) {
                continue;
            }
            int colon = entry.indexOf(':');
            if (colon < 0) {
                // a uuid without a sequence number: the whole history of the server
                bucket(entry, "");
                continue;
            }
            String uuid = entry.substring(0, colon).trim();
            // The tag of a GTID applies to the sequence numbers that follow it: uuid:1-5:tag:7
            // holds the transactions 1 to 5 without a tag and the transaction 7 of the tag.
            String tag = "";
            for (String item : entry.substring(colon + 1).split(":")) {
                String s = item.trim();
                if (s.isEmpty()) {
                    continue;
                }
                if (isTag(s)) {
                    tag = s.toLowerCase(Locale.ROOT);
                    continue;
                }
                List<long[]> intervals = bucket(uuid, tag);
                try {
                    int dash = s.indexOf('-');
                    if (dash < 0) {
                        long n = Long.parseLong(s);
                        addSequence(intervals, n, n);
                    } else {
                        long from = Long.parseLong(s.substring(0, dash).trim());
                        long to = Long.parseLong(s.substring(dash + 1).trim());
                        addSequence(intervals, from, to);
                    }
                } catch (NumberFormatException e) {
                    // a malformed GTID is ignored, it must not break the capture
                }
            }
        }
    }

    /**
     * The intervals of a tag of a uuid.
     *
     * @param uuid the uuid of the server
     * @param tag  the tag of the transactions, empty when they have none
     * @return the intervals
     */
    private List<long[]> bucket(String uuid, String tag) {
        return byUuid.computeIfAbsent(uuid, k -> new LinkedHashMap<>()).computeIfAbsent(tag, k -> new ArrayList<>());
    }

    /**
     * Whether a part of a set is a tag and not a sequence number.
     *
     * <p>A tag is what MySQL accepts: a letter or an underscore, then letters, digits and
     * underscores. The tag is put in lower case, like MySQL does.
     *
     * @param value the part
     * @return whether it is a tag
     */
    private static boolean isTag(String value) {
        if (value.isEmpty() || value.length() > MAX_TAG_LENGTH) {
            return false;
        }
        char first = value.charAt(0);
        if (!isLetter(first) && first != '_') {
            return false;
        }
        for (int i = 1; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!isLetter(c) && !isDigit(c) && c != '_') {
                return false;
            }
        }
        return true;
    }

    private static boolean isLetter(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    /**
     * Adds a sequence number (or an interval) to the intervals of a uuid, merging the intervals
     * that touch it.
     *
     * @param intervals the intervals of the uuid
     * @param from      the first sequence number
     * @param to        the last sequence number
     */
    private static void addSequence(List<long[]> intervals, long from, long to) {
        long lo = Math.min(from, to);
        long hi = Math.max(from, to);
        int i = 0;
        while (i < intervals.size()) {
            long[] interval = intervals.get(i);
            if (interval[1] + 1 < lo) {
                // strictly before: keep it
                i++;
                continue;
            }
            if (interval[0] > hi + 1) {
                // strictly after: the new interval goes in front of it
                break;
            }
            // the intervals touch: they are merged into one
            lo = Math.min(lo, interval[0]);
            hi = Math.max(hi, interval[1]);
            intervals.remove(i);
        }
        int pos = 0;
        while (pos < intervals.size() && intervals.get(pos)[0] < lo) {
            pos++;
        }
        intervals.add(pos, new long[] {lo, hi});
    }

    /**
     * @param intervals the intervals of a uuid
     * @return the intervals as a text ({@code 1-42:44})
     */
    private static String render(List<long[]> intervals) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < intervals.size(); i++) {
            if (i > 0) {
                sb.append(':');
            }
            long[] interval = intervals.get(i);
            sb.append(interval[0]);
            if (interval[1] != interval[0]) {
                sb.append('-').append(interval[1]);
            }
        }
        return sb.toString();
    }

    /**
     * @return the set in the format of MySQL ({@code uuid:1-42,other:7}), an empty string when the
     *         set is empty
     */
    public String toSetString() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Map<String, List<long[]>>> entry : byUuid.entrySet()) {
            String uuid = entry.getKey();
            Map<String, List<long[]>> tags = entry.getValue();
            List<long[]> untagged = tags.get("");
            List<String> parts = new ArrayList<>();
            if (untagged != null && !untagged.isEmpty()) {
                parts.add(render(untagged));
            }
            for (Map.Entry<String, List<long[]>> tag : tags.entrySet()) {
                if (tag.getKey().isEmpty() || tag.getValue().isEmpty()) {
                    continue;
                }
                parts.add(tag.getKey() + ":" + render(tag.getValue()));
            }
            if (parts.isEmpty()) {
                if (untagged != null) {
                    // a uuid without a sequence number: the whole history of that server
                    append(sb, uuid);
                }
                continue;
            }
            append(sb, uuid);
            for (String part : parts) {
                sb.append(':').append(part);
            }
        }
        return sb.toString();
    }

    /**
     * Appends a uuid to the set, with the separator that MySQL expects.
     *
     * @param sb   the set
     * @param uuid the uuid
     */
    private static void append(StringBuilder sb, String uuid) {
        if (sb.length() > 0) {
            sb.append(',');
        }
        sb.append(uuid);
    }

    /**
     * @return whether the set is empty
     */
    public boolean isEmpty() {
        for (Map<String, List<long[]>> tags : byUuid.values()) {
            for (List<long[]> intervals : tags.values()) {
                if (!intervals.isEmpty()) {
                    return false;
                }
            }
        }
        return true;
    }

    @Override
    public String toString() {
        return toSetString();
    }
}
