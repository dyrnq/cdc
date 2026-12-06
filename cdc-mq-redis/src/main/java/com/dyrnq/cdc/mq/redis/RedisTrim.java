package com.dyrnq.cdc.mq.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.resps.StreamGroupInfo;

/**
 * The trimming of a Redis Stream.
 *
 * <p>The trimming of Redis does not know the consumer groups: {@code XTRIM} only takes a bound of
 * ids, and the entries that were delivered but not acknowledged are in the stream like the
 * others. A trimming that ignores them drops the messages of a sink that is catching up, and
 * they are gone: the consumer reads an entry whose content is not there any more.
 *
 * <p>The bound is therefore the id of the oldest entry that a consumer group has not consumed
 * yet: the entries before it are consumed by every group, so they can be dropped, and the
 * entries that are still to be read are kept. The bound never goes backwards — an entry that has
 * been consumed is never delivered again — so a bound that is computed now stays valid.
 *
 * <p>A stream that has no consumer group is a stream that nobody has read: every one of its
 * entries is still to be read, so none of them may be dropped. Such a bound is not "everything
 * has been consumed" but "nothing may be dropped", and a stream that does not exist is kept as
 * well: there is nothing to trim.
 *
 * <p>The check of the consumer groups and the trimming are **one atomic operation** (a Lua
 * script of Redis): the groups are read again inside the script, and the trimming is skipped
 * when the stream changed under the check — a consumer group that appeared, that disappeared or
 * that was recreated. The check and the trimming on the Java side would leave a window between
 * them, and a sink that starts in that window (a group that reads from the first entry) would
 * lose the messages that it has to read: they would be trimmed before its group exists.
 */
final class RedisTrim {

    private RedisTrim() {}

    /**
     * The script that trims a stream.
     *
     * <p>It reads the consumer groups again, refuses to trim when the stream changed under the
     * check, computes the bound of the trimming (the oldest entry that a group has not consumed
     * yet) and trims the stream.
     *
     * <p>The arguments:
     * <ul>
     *     <li>the maximum length of the stream (0: the length is not bounded);</li>
     *     <li>how long an entry is kept, in seconds (0: the entries are kept for ever);</li>
     *     <li>the current time (epoch millis);</li>
     *     <li>the number of the consumer groups of the check;</li>
     *     <li>the groups of the check: the name of the group and the id of the last entry that
     *         it received.</li>
     * </ul>
     *
     * <p>It returns the number of the entries that are left in the stream.
     */
    static final String SCRIPT = """
            local key = KEYS[1]
            local maxLen = tonumber(ARGV[1])
            local ageSeconds = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local count = tonumber(ARGV[4])

            -- the ids of the entries are compared by their numbers, not by their text: "9-0" is
            -- older than "10-0"
            local function older(a, b)
              local ams, aseq = string.match(a, '^(%d+)%-(%d+)$')
              local bms, bseq = string.match(b, '^(%d+)%-(%d+)$')
              if ams == nil or bms == nil then
                return a < b
              end
              ams = tonumber(ams)
              aseq = tonumber(aseq)
              bms = tonumber(bms)
              bseq = tonumber(bseq)
              if ams ~= bms then
                return ams < bms
              end
              return aseq < bseq
            end

            if redis.call('EXISTS', key) == 0 then
              -- the stream does not exist: there is nothing to trim
              return 0
            end

            -- the groups of the check
            local checked = {}
            for i = 1, count do
              checked[ARGV[3 + 2 * i]] = ARGV[4 + 2 * i]
            end

            -- the fields of a consumer group: the reply is a map (Redis 7 with RESP3) or a flat
            -- list of the names and of the values (Redis 6, and RESP2)
            local function field(group, wanted)
              if group[wanted] ~= nil then
                return group[wanted]
              end
              for i = 1, #group - 1 do
                if group[i] == wanted then
                  return group[i + 1]
                end
              end
              return nil
            end

            -- the groups of the stream, now
            local info = redis.call('XINFO', 'GROUPS', key)
            if #info == 0 then
              -- no consumer group has read the stream: every entry of it is still to be read
              return redis.call('XLEN', key)
            end
            local groups = {}
            for i = 1, #info do
              local group = info[i]
              groups[field(group, 'name')] = field(group, 'last-delivered-id')
            end

            -- the state of the stream has to be the one of the check
            for name, last in pairs(groups) do
              if checked[name] == nil or older(last, checked[name]) then
                -- a consumer group appeared, or it was recreated: it may have to read the
                -- entries that the check found, so nothing is trimmed
                return redis.call('XLEN', key)
              end
            end
            for name in pairs(checked) do
              if groups[name] == nil then
                -- a consumer group disappeared: nothing is trimmed
                return redis.call('XLEN', key)
              end
            end

            -- the oldest entry that a consumer group has not consumed yet: the entries that were
            -- delivered but not acknowledged, and the ones that were never delivered
            local bound = nil
            for name, last in pairs(groups) do
              local candidate = nil
              local pending = redis.call('XPENDING', key, name)
              if tonumber(pending[1]) > 0 then
                candidate = pending[2]
              else
                -- the first entry that the group did not receive
                local entries = redis.call('XRANGE', key, '(' .. last, '+', 'COUNT', 1)
                if #entries > 0 then
                  candidate = entries[1][1]
                end
              end
              if candidate ~= nil and (bound == nil or older(candidate, bound)) then
                bound = candidate
              end
            end

            -- the entries that are too old
            local ageBound = nil
            if ageSeconds > 0 then
              ageBound = tostring(now - ageSeconds * 1000) .. '-0'
            end

            if bound == nil then
              -- every consumer group has consumed everything that is in the stream: the entries
              -- may be dropped, by age and by length
              if ageBound ~= nil then
                redis.call('XTRIM', key, 'MINID', ageBound)
              end
              if maxLen > 0 then
                redis.call('XTRIM', key, 'MAXLEN', maxLen)
              end
            else
              -- the entries that are still to be read are kept: the bound is the oldest of them
              local point = bound
              if ageBound ~= nil and older(ageBound, point) then
                point = ageBound
              end
              redis.call('XTRIM', key, 'MINID', point)
            end

            return redis.call('XLEN', key)
            """;

    /**
     * The consumer groups of a stream: the state that the trimming depends on.
     *
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @return the name of every group and the id of the last entry that it received, an empty
     *         map when the stream does not exist or when no consumer group has read it
     */
    static Map<String, String> groups(Jedis jedis, String streamKey) {
        List<StreamGroupInfo> groups;
        try {
            groups = jedis.xinfoGroups(streamKey);
        } catch (JedisDataException e) {
            // the stream does not exist (any more): there is nothing to trim
            return Map.of();
        }
        Map<String, String> state = new LinkedHashMap<>();
        for (StreamGroupInfo group : groups) {
            StreamEntryID last = group.getLastDeliveredId();
            state.put(group.getName(), last == null ? "0-0" : id(last));
        }
        return state;
    }

    /**
     * Trims a stream.
     *
     * <p>The check of the consumer groups and the trimming are one atomic operation: the groups
     * are read again inside the script, and the trimming is skipped when the stream changed
     * under the check. Nothing that a consumer group has to read is ever dropped because of it.
     *
     * @param jedis      the connection
     * @param streamKey  the key of the stream
     * @param checked    the consumer groups of the check (the name of the group and the id of the
     *                   last entry that it received)
     * @param maxLen     the maximum length of the stream, 0 when it is not trimmed by its length
     * @param ageSeconds how long an entry is kept, 0 when it is not trimmed by its age
     * @param now        the current time (epoch millis)
     * @return the number of the entries that are left in the stream
     */
    static long trim(
            Jedis jedis, String streamKey, Map<String, String> checked, long maxLen, long ageSeconds, long now) {
        List<String> args = new ArrayList<>();
        args.add(String.valueOf(maxLen));
        args.add(String.valueOf(ageSeconds));
        args.add(String.valueOf(now));
        args.add(String.valueOf(checked.size()));
        for (Map.Entry<String, String> group : checked.entrySet()) {
            args.add(group.getKey());
            args.add(group.getValue());
        }
        Object result = jedis.eval(SCRIPT, List.of(streamKey), args);
        return result instanceof Long ? (Long) result : 0L;
    }

    /**
     * @param id the id of an entry
     * @return the id in the form of Redis ("1700000000000-0")
     */
    static String id(StreamEntryID id) {
        return id.getTime() + "-" + id.getSequence();
    }
}
