package com.dyrnq.cdc.mq.redis;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import com.dyrnq.cdc.model.CdcHeaders;
import com.dyrnq.cdc.spi.mq.MqConsumer;
import com.dyrnq.cdc.spi.mq.MqMessage;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XClaimParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamConsumerInfo;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.resps.StreamGroupInfo;
import redis.clients.jedis.resps.StreamPendingEntry;
import redis.clients.jedis.resps.StreamPendingSummary;

/**
 * Redis Streams consumer implementation.
 *
 * <p>The consumption uses a consumer group, so the semantics are the ones of the Kafka
 * implementation: the offset is committed only after the batch has been processed, and a crash
 * in between replays the batch instead of losing it.
 *
 * <p>How the at-least-once semantics are built on the streams:
 * <ul>
 *     <li>a stream is read with {@code XREADGROUP}, which delivers the entries to the consumer
 *         and puts them into the pending list of the group - the pending list is the
 *         bookkeeping of "delivered but not acknowledged";</li>
 *     <li>the entry is acknowledged ({@code XACK}) when the batch has been processed, so an
 *         entry that is still pending after a crash is delivered again;</li>
 *     <li>the pending entries of a consumer that died belong to it, so they are only delivered
 *         again when another consumer claims them ({@code XCLAIM}) - the claim happens during the
 *         maintenance of the subscription, whatever the way the topics were subscribed;</li>
 *     <li>the pending entries of the consumer itself are read first, so that the messages that
 *         were not processed keep their place in front of the new ones.</li>
 *     <li>an entry whose content is gone (it was trimmed in the stream before it could be read)
 *         is acknowledged and reported as unreadable, so that it does not block the partition for
 *         ever.</li>
 * </ul>
 *
 * <p>Redis has no server side subscription by a pattern, so the topics of the pattern are
 * resolved from the registry of the topics (the sorted set the producers write into) and the
 * subscription is refreshed periodically. A topic that is not published any more leaves the
 * registry and its subscription is dropped, so that neither the registry nor the list of the
 * subscribed streams grows with every table that ever existed. A subscription is only dropped
 * when its stream holds nothing that has to be read any more: the entries that were delivered
 * but not acknowledged, and the entries that were never delivered at all.
 */
public class RedisMqConsumer implements MqConsumer {

    private static final Logger LOG = Logger.getLogger(RedisMqConsumer.class.getName());

    /**
     * The id that reads the entries that were delivered to this consumer but not acknowledged.
     */
    private static final StreamEntryID PENDING_ID = new StreamEntryID(0, 0);

    /**
     * The id that reads the entries that were never delivered to any consumer of the group.
     */
    private static final StreamEntryID NEW_ID = StreamEntryID.UNRECEIVED_ENTRY;

    private final JedisPool pool;

    private final RedisOptions options;

    private final String groupId;

    private final String consumerName;

    /**
     * The pattern of the subscription, empty when the topics are subscribed one by one.
     */
    private volatile String pattern = "";

    /**
     * The subscribed topics, in the CDC topic space.
     */
    private final List<String> topics = new ArrayList<>();

    /**
     * The topics that were subscribed one by one (not by a pattern).
     *
     * <p>They are never dropped by the cleanup of the subscriptions: the caller asked for them
     * explicitly, so it is not up to the registry to decide that they are gone.
     */
    private final Set<String> explicit = new LinkedHashSet<>();

    /**
     * The entries that have been delivered but not acknowledged yet, per stream.
     */
    private final Map<String, List<StreamEntryID>> toAck = new LinkedHashMap<>();

    /**
     * The last acknowledged entry of a stream, per stream.
     *
     * <p>The value is the id of the entry ({@code 1700000000000-0}): the Redis Streams have no
     * offset, the id of the entry is the position of the stream.
     */
    private final Map<String, String> committed = new LinkedHashMap<>();

    private final Object lock = new Object();

    /**
     * @param options the options of the implementation
     * @param groupId the consumer group
     */
    public RedisMqConsumer(RedisOptions options, String groupId) {
        this(options, groupId, options.consumerName(groupId));
    }

    /**
     * @param options  the options of the implementation
     * @param groupId  the consumer group
     * @param consumer the name of the consumer inside the group
     */
    public RedisMqConsumer(RedisOptions options, String groupId, String consumer) {
        this.options = options;
        this.groupId = groupId == null || groupId.isBlank() ? "cdc-sink" : groupId;
        this.consumerName = consumer == null || consumer.isBlank() ? this.groupId : consumer;
        this.pool = RedisClients.createPool(options);
        LOG.info("the Redis Streams consumer is created: " + options.host() + ":" + options.port()
                + " db=" + options.database()
                + " tls=" + options.tls()
                + " group=" + this.groupId
                + " consumer=" + this.consumerName
                + " autoOffsetReset=" + options.autoOffsetReset());
    }

    @Override
    public void subscribe(Collection<String> topics) {
        try (Jedis jedis = pool.getResource()) {
            for (String topic : topics) {
                addTopic(jedis, topic);
                synchronized (lock) {
                    explicit.add(topic);
                }
            }
        }
    }

    @Override
    public void subscribeByPattern(String pattern) {
        // The topics of the pattern are resolved from the registry of the topics, the refresh
        // picks up the ones that appear while the sink runs
        this.pattern = pattern == null ? "" : pattern;
        try (Jedis jedis = pool.getResource()) {
            resolve(jedis);
        }
    }

    @Override
    public List<MqMessage> poll(Duration timeout) {
        long start = System.nanoTime();
        List<MqMessage> out = new ArrayList<>();
        try (Jedis jedis = pool.getResource()) {
            // The entries that were delivered but not acknowledged come first: they are the ones
            // of a batch that was not processed when the process died.
            read(jedis, out, PENDING_ID);
            if (out.isEmpty()) {
                read(jedis, out, NEW_ID);
            }
        }
        long elapsed = (System.nanoTime() - start) / 1_000_000L;
        long remaining = (timeout == null ? 0L : timeout.toMillis()) - elapsed;
        if (out.isEmpty() && remaining > 0) {
            // The poll waits for the rest of its timeout, so that the caller does not spin on an
            // empty batch.
            try {
                Thread.sleep(remaining);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return out;
    }

    @Override
    public void commit() {
        Map<String, List<StreamEntryID>> pending;
        synchronized (lock) {
            if (toAck.isEmpty()) {
                return;
            }
            pending = new LinkedHashMap<>(toAck);
            toAck.clear();
        }
        try (Jedis jedis = pool.getResource()) {
            for (Map.Entry<String, List<StreamEntryID>> e : pending.entrySet()) {
                List<StreamEntryID> ids = e.getValue();
                long acked = jedis.xack(e.getKey(), groupId, ids.toArray(new StreamEntryID[0]));
                StreamEntryID last = ids.get(ids.size() - 1);
                synchronized (lock) {
                    committed.put(e.getKey(), entryId(last));
                }
                if (acked < ids.size()) {
                    // The entries that were not acknowledged have been claimed by another
                    // consumer in the meantime: they are delivered again, which the at-least-once
                    // semantics allow.
                    LOG.log(
                            Level.WARNING,
                            "only " + acked + " of " + ids.size() + " entries could be acknowledged on " + e.getKey());
                }
            }
        }
    }

    @Override
    public void refresh() {
        try (Jedis jedis = pool.getResource()) {
            if (!pattern.isEmpty()) {
                resolve(jedis);
            }
            cleanup(jedis);
            maintain(jedis);
        }
    }

    @Override
    public void maintain() {
        try (Jedis jedis = pool.getResource()) {
            maintain(jedis);
        }
    }

    /**
     * Hand over the messages that a consumer that died left behind and drop the consumers that
     * are gone.
     *
     * @param jedis the connection
     */
    private void maintain(Jedis jedis) {
        claim(jedis);
        dropDeadConsumers(jedis);
    }

    /**
     * The Redis Streams have no offset.
     *
     * <p>The position of a stream is the id of its last acknowledged entry (see
     * {@link #committedPositions()}), so there is nothing to expose here: a number that looks
     * like an offset but is not one would be a lie.
     *
     * @return always an empty map
     */
    @Override
    public Map<String, Map<String, Long>> committedOffsets() {
        return Map.of();
    }

    @Override
    public Map<String, String> committedPositions() {
        Map<String, String> out = new LinkedHashMap<>();
        synchronized (lock) {
            for (Map.Entry<String, String> e : committed.entrySet()) {
                out.put(options.topicOf(e.getKey()), e.getValue());
            }
        }
        return out;
    }

    /**
     * The entries that were delivered but not acknowledged yet.
     *
     * <p>They are the entries of the pending list of the group: the ones of a batch that is being
     * processed, and the ones of a consumer that died (they are delivered again when another
     * consumer claims them).
     *
     * @return topic -&gt; the number of the entries
     */
    @Override
    public Map<String, Long> pendingMessages() {
        Map<String, Long> out = new LinkedHashMap<>();
        try (Jedis jedis = pool.getResource()) {
            for (String topic : subscribedTopics()) {
                long pending = pendingCount(jedis, topic);
                if (pending > 0) {
                    out.put(topic, pending);
                }
            }
        }
        return out;
    }

    @Override
    public Collection<String> subscribedTopics() {
        synchronized (lock) {
            return List.copyOf(topics);
        }
    }

    @Override
    public void close() {
        // The entries that have not been acknowledged are left in the pending list: they are
        // delivered again, either by this consumer or by the one that claims them.
        pool.close();
    }

    /**
     * Read the entries of the subscribed streams.
     *
     * @param jedis the connection
     * @param out   the messages that are read
     * @param id    the id of the read: the pending entries or the new ones
     */
    private void read(Jedis jedis, List<MqMessage> out, StreamEntryID id) {
        Map<String, StreamEntryID> streams = new LinkedHashMap<>();
        synchronized (lock) {
            for (String topic : topics) {
                streams.put(options.streamKey(topic), id);
            }
        }
        if (streams.isEmpty()) {
            return;
        }
        XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(options.maxPollRecords());
        Map<String, List<StreamEntry>> entries;
        try {
            entries = jedis.xreadGroupAsMap(groupId, consumerName, params, streams);
        } catch (JedisDataException e) {
            // The group is gone (it was deleted, or the stream it was on was removed): it is
            // created again, the entries of the stream are read from its beginning.
            if (!String.valueOf(e.getMessage()).contains("NOGROUP")) {
                throw e;
            }
            LOG.log(Level.WARNING, "the consumer group is gone, it is created again: " + e.getMessage());
            for (String topic : streams.keySet()) {
                createGroup(jedis, topic);
            }
            return;
        }
        collect(entries, out);
    }

    /**
     * Turn the entries of the streams into messages and remember their ids, so that they are
     * acknowledged when the batch has been processed.
     *
     * @param entries the entries that were read
     * @param out     the messages
     */
    private void collect(Map<String, List<StreamEntry>> entries, List<MqMessage> out) {
        if (entries == null) {
            // nothing was delivered
            return;
        }
        for (Map.Entry<String, List<StreamEntry>> e : entries.entrySet()) {
            String streamKey = e.getKey();
            String topic = options.topicOf(streamKey);
            for (StreamEntry entry : e.getValue()) {
                Map<String, String> fields = entry.getFields();
                if (fields == null || fields.isEmpty()) {
                    // The content of the entry is gone: it was trimmed in the stream before it
                    // could be read. The entry is acknowledged (it must not block the partition
                    // for ever) and the loss is reported to the sink, which writes it to the
                    // dead letter.
                    unreadable(out, streamKey, topic, entry);
                    continue;
                }
                MqMessage message = new MqMessage();
                message.setTopic(topic);
                String body = fields.get(RedisMqProducer.FIELD_BODY);
                message.setValue(body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8));
                message.setKey(fields.get(RedisMqProducer.FIELD_KEY));
                Map<String, String> headers = new LinkedHashMap<>();
                for (Map.Entry<String, String> f : fields.entrySet()) {
                    if (RedisMqProducer.FIELD_BODY.equals(f.getKey()) || RedisMqProducer.FIELD_KEY.equals(f.getKey())) {
                        continue;
                    }
                    headers.put(f.getKey(), f.getValue());
                }
                message.setHeaders(headers);
                out.add(message);

                synchronized (lock) {
                    toAck.computeIfAbsent(streamKey, k -> new ArrayList<>()).add(entry.getID());
                }
            }
        }
    }

    /**
     * Reports an entry whose content is gone.
     *
     * <p>The entry was delivered to the consumer but it is not in the stream any more: it was
     * trimmed before it could be read (the trimming of the producer does not know the pending
     * list of the groups, it is bounded by the entries that were not read yet, but a group that
     * reads late can still be too late). The change cannot be landed, and retrying it never
     * succeeds: the entry is acknowledged and the loss is reported, so that the partition moves
     * on and the sink writes the loss to its dead letter.
     *
     * @param out       the messages
     * @param streamKey the stream the entry belongs to
     * @param topic     the CDC topic of the stream
     * @param entry     the entry
     */
    private void unreadable(List<MqMessage> out, String streamKey, String topic, StreamEntry entry) {
        MqMessage message = new MqMessage();
        message.setTopic(topic);
        message.setValue(new byte[0]);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(
                CdcHeaders.UNREADABLE,
                "the content of the entry " + entryId(entry.getID()) + " was trimmed in the stream before it could be"
                        + " read");
        message.setHeaders(headers);
        out.add(message);

        synchronized (lock) {
            toAck.computeIfAbsent(streamKey, k -> new ArrayList<>()).add(entry.getID());
        }
        LOG.log(
                Level.WARNING,
                "the content of the entry " + entryId(entry.getID()) + " of " + topic
                        + " is gone: it was trimmed in the stream before it could be read");
    }

    /**
     * Resolve the topics of the pattern and subscribe to the ones that are new.
     *
     * @param jedis the connection
     */
    private void resolve(Jedis jedis) {
        Pattern regex;
        try {
            regex = Pattern.compile(pattern);
        } catch (Exception e) {
            LOG.log(Level.WARNING, "the topic pattern is not a valid regular expression: " + pattern, e);
            return;
        }
        Set<String> published = RedisRegistry.read(jedis, options.registryKey(), options.registryTtlMs());
        for (String topic : published) {
            if (!regex.matcher(topic).matches()) {
                continue;
            }
            synchronized (lock) {
                if (topics.contains(topic)) {
                    continue;
                }
            }
            addTopic(jedis, topic);
        }
    }

    /**
     * Clean the registry up and drop the subscriptions of the topics that are not published any
     * more.
     *
     * <p>A topic that left the registry is not published any more, so the subscription to it is
     * dropped: otherwise the list of the subscribed streams grows with every table that ever
     * existed. A topic that still has something to read keeps its subscription: the entries that
     * were delivered but not acknowledged, and the entries that were never delivered at all.
     *
     * @param jedis the connection
     */
    private void cleanup(Jedis jedis) {
        long ttl = options.registryTtlMs();
        if (ttl <= 0) {
            return;
        }
        RedisRegistry.prune(jedis, options.registryKey(), ttl);
        Set<String> published = RedisRegistry.read(jedis, options.registryKey(), ttl);
        List<String> stale = new ArrayList<>();
        synchronized (lock) {
            for (String topic : topics) {
                if (!explicit.contains(topic) && !published.contains(topic)) {
                    stale.add(topic);
                }
            }
        }
        for (String topic : stale) {
            if (!drained(jedis, topic)) {
                continue;
            }
            synchronized (lock) {
                topics.remove(topic);
            }
            LOG.info("the topic " + topic + " is not published any more, the subscription is dropped");
        }
    }

    /**
     * Whether the stream of the topic holds nothing that has to be read any more.
     *
     * <p>The pending list of the group holds the entries that were delivered but not acknowledged.
     * It does not hold the entries that were never delivered: those wait in the stream, and a
     * subscription that is dropped while they wait leaves them there for ever - they are never
     * read and the changes of the source are lost without a trace.
     *
     * <p>The entries that were never delivered are the ones whose id is greater than the id of the
     * last entry the group delivered. When that cannot be read (the group is gone, the command
     * fails), the subscription is kept: a subscription that is too many is a smaller problem than
     * a subscription that is missing.
     *
     * @param jedis the connection
     * @param topic the CDC topic
     * @return whether nothing is left to read in the stream of the topic
     */
    private boolean drained(Jedis jedis, String topic) {
        if (pending(jedis, topic)) {
            // the entries that were delivered but not acknowledged are still to be read
            return false;
        }
        String streamKey = options.streamKey(topic);
        try {
            StreamGroupInfo group = group(jedis, streamKey);
            if (group == null) {
                // The group is gone: the entries of the stream were never delivered to anybody,
                // so they are still to be read.
                return false;
            }
            StreamEntryID delivered = group.getLastDeliveredId();
            StreamEntryID last = jedis.xinfoStream(streamKey).getLastGeneratedId();
            if (delivered == null || last == null) {
                // the position of the group is not known: the subscription is kept
                return false;
            }
            // The entries whose id is greater than the last delivered one were never delivered.
            return delivered.compareTo(last) >= 0;
        } catch (JedisDataException e) {
            // the stream does not exist (any more): there is nothing to read
            return true;
        }
    }

    /**
     * The consumer group of a stream.
     *
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @return the group, {@code null} when the stream has no such group
     */
    private StreamGroupInfo group(Jedis jedis, String streamKey) {
        for (StreamGroupInfo group : jedis.xinfoGroups(streamKey)) {
            if (groupId.equals(group.getName())) {
                return group;
            }
        }
        return null;
    }

    /**
     * @param jedis the connection
     * @param topic the CDC topic
     * @return whether the stream of the topic has entries that were not acknowledged
     */
    private boolean pending(Jedis jedis, String topic) {
        return pendingCount(jedis, topic) > 0;
    }

    /**
     * The number of the entries of the pending list of the group.
     *
     * @param jedis the connection
     * @param topic the CDC topic
     * @return the number of the entries that were delivered but not acknowledged yet
     */
    private long pendingCount(Jedis jedis, String topic) {
        try {
            StreamPendingSummary summary = jedis.xpending(options.streamKey(topic), groupId);
            return summary == null ? 0L : summary.getTotal();
        } catch (JedisDataException e) {
            // the stream does not exist (any more): there is nothing pending
            return 0L;
        }
    }

    /**
     * @param id the id of an entry
     * @return the id in the form of Redis ("1700000000000-0")
     */
    private static String entryId(StreamEntryID id) {
        return id.getTime() + "-" + id.getSequence();
    }

    /**
     * Subscribe to a topic: the consumer group is created on its stream.
     *
     * @param jedis the connection
     * @param topic the CDC topic
     */
    private void addTopic(Jedis jedis, String topic) {
        String streamKey = options.streamKey(topic);
        createGroup(jedis, streamKey);
        synchronized (lock) {
            if (!topics.contains(topic)) {
                topics.add(topic);
            }
        }
    }

    /**
     * Create the consumer group on a stream, an existing group is left alone.
     *
     * @param jedis     the connection
     * @param streamKey the key of the stream
     */
    private void createGroup(Jedis jedis, String streamKey) {
        try {
            jedis.xgroupCreate(streamKey, groupId, startId(), true);
        } catch (JedisDataException e) {
            if (!String.valueOf(e.getMessage()).contains("BUSYGROUP")) {
                throw e;
            }
        }
    }

    /**
     * Claim the entries that were delivered to a consumer that died, so that they are delivered
     * again instead of staying in the pending list forever.
     *
     * <p>The entries of this consumer are never claimed: they are the ones that are being
     * processed, and taking them would deliver them a second time (the pending entries of a
     * consumer are read first, so the same change would be landed twice).
     *
     * @param jedis the connection
     */
    private void claim(Jedis jedis) {
        long minIdle = options.claimMinIdleMs();
        if (minIdle <= 0) {
            return;
        }
        for (String topic : subscribedTopics()) {
            String streamKey = options.streamKey(topic);
            try {
                for (StreamConsumerInfo consumer : jedis.xinfoConsumers(streamKey, groupId)) {
                    if (consumerName.equals(consumer.getName())) {
                        continue;
                    }
                    List<StreamEntryID> ids = idleEntries(jedis, streamKey, consumer.getName(), minIdle);
                    if (ids.isEmpty()) {
                        continue;
                    }
                    jedis.xclaim(
                            streamKey,
                            groupId,
                            consumerName,
                            minIdle,
                            XClaimParams.xClaimParams(),
                            ids.toArray(new StreamEntryID[0]));
                    LOG.log(
                            Level.INFO,
                            "claimed " + ids.size() + " pending entries of " + topic + " from the consumer "
                                    + consumer.getName());
                }
            } catch (Exception e) {
                LOG.log(Level.WARNING, "failed to claim the pending entries of " + topic + ": " + e.getMessage());
            }
        }
    }

    /**
     * The entries of a consumer that have been waiting for too long.
     *
     * @param jedis     the connection
     * @param streamKey the key of the stream
     * @param consumer  the name of the consumer
     * @param minIdle   how long an entry has to be unacknowledged (milliseconds)
     * @return the ids of the entries
     */
    private List<StreamEntryID> idleEntries(Jedis jedis, String streamKey, String consumer, long minIdle) {
        List<StreamPendingEntry> pending = jedis.xpending(
                streamKey,
                groupId,
                XPendingParams.xPendingParams("-", "+", options.maxPollRecords())
                        .idle(minIdle)
                        .consumer(consumer));
        List<StreamEntryID> ids = new ArrayList<>();
        for (StreamPendingEntry entry : pending) {
            ids.add(entry.getID());
        }
        return ids;
    }

    /**
     * Drop the consumers of the group that are gone.
     *
     * <p>A consumer that died stays in the group until it is dropped, and the name of a consumer
     * holds the pid of the process that created it, so the group grows with every restart of the
     * sink. A consumer that holds nothing is dropped: {@code XGROUP DELCONSUMER} deletes the
     * pending entries of the consumer it removes, so a consumer that still holds entries is kept
     * (its entries are not lost, they are claimed).
     *
     * @param jedis the connection
     */
    private void dropDeadConsumers(Jedis jedis) {
        long minIdle = options.claimMinIdleMs();
        for (String topic : subscribedTopics()) {
            String streamKey = options.streamKey(topic);
            try {
                for (StreamConsumerInfo consumer : jedis.xinfoConsumers(streamKey, groupId)) {
                    if (consumerName.equals(consumer.getName())) {
                        continue;
                    }
                    if (consumer.getPending() > 0) {
                        // the entries of the consumer are not lost, but they cannot be dropped
                        // with it either
                        continue;
                    }
                    if (minIdle > 0 && consumer.getIdle() < minIdle) {
                        // the consumer is not gone yet, it may only be idle for a moment
                        continue;
                    }
                    jedis.xgroupDelConsumer(streamKey, groupId, consumer.getName());
                    LOG.log(
                            Level.INFO,
                            "the consumer " + consumer.getName() + " of " + topic
                                    + " is gone, it is dropped from the group");
                }
            } catch (Exception e) {
                LOG.log(Level.WARNING, "failed to drop the dead consumers of " + topic + ": " + e.getMessage());
            }
        }
    }

    /**
     * @return the id the consumer group starts at
     */
    private StreamEntryID startId() {
        return "latest".equalsIgnoreCase(options.autoOffsetReset()) ? StreamEntryID.XGROUP_LAST_ENTRY : PENDING_ID;
    }

    /**
     * @return the options of the implementation
     */
    public RedisOptions options() {
        return options;
    }
}
