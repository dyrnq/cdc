package com.dyrnq.cdc.mysql;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The set of the GTIDs that have been executed, in the format of MySQL.
 *
 * <p>A GTID looks like {@code 3e11fa47-71ca-11e1-9e33-c80aa9429562:42}: the uuid of the server and
 * the sequence number of the transaction. The set merges the sequence numbers of the same uuid into
 * intervals ({@code uuid:1-42}), so that it stays short even after a long run.
 *
 * <p>This is the format that the {@code COM_BINLOG_DUMP_GTID} command expects: the server then
 * sends the transactions whose GTID is <b>not</b> in the set. It is therefore the position of the
 * GTID mode: a single GTID is not enough (the server would send everything else again), the whole
 * set is.
 */
public class GtidSet {

    /**
     * The intervals of the sequence numbers, per uuid.
     *
     * <p>The list is kept sorted and the intervals are merged, so there is normally one interval
     * per uuid.
     */
    private final Map<String, List<long[]>> byUuid = new LinkedHashMap<>();

    /**
     * Adds a GTID ({@code uuid:42}) or a whole set ({@code uuid:1-42,other:7}) to the set.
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
                byUuid.computeIfAbsent(entry, k -> new ArrayList<>());
                continue;
            }
            String uuid = entry.substring(0, colon).trim();
            List<long[]> intervals = byUuid.computeIfAbsent(uuid, k -> new ArrayList<>());
            for (String seq : entry.substring(colon + 1).split(":")) {
                String s = seq.trim();
                if (s.isEmpty()) {
                    continue;
                }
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
     * @return the set in the format of MySQL ({@code uuid:1-42,other:7}), an empty string when the
     *         set is empty
     */
    public String toSetString() {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, List<long[]>> entry : byUuid.entrySet()) {
            List<long[]> intervals = entry.getValue();
            if (intervals.isEmpty()) {
                // a uuid without a sequence number: the whole history of that server
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(entry.getKey());
                continue;
            }
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(entry.getKey()).append(':');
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
        }
        return sb.toString();
    }

    /**
     * @return whether the set is empty
     */
    public boolean isEmpty() {
        for (List<long[]> intervals : byUuid.values()) {
            if (!intervals.isEmpty()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String toString() {
        return toSetString();
    }
}
