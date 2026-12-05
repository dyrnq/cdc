package com.dyrnq.cdc.ha.redis.election;

import java.util.List;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeadershipLock;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.SetParams;

/**
 * Leader election of the capture side, based on a lock in Redis.
 *
 * <p>The lock is a key that holds a token and a lease:
 *
 * <pre>{@code
 * SET cdc:lock:cdc-capture:10.0.0.9:3306 <token> NX PX 10000
 * }</pre>
 *
 * <p>The flow:
 *
 * <ol>
 *     <li>a standby calls {@link #tryAcquire()} every few seconds - the {@code SET ... NX} only
 *         succeeds when the key does not exist, so at most one candidate wins;</li>
 *     <li>the leader calls {@link #verify()} periodically: the script checks that the key still
 *         holds its own token and renews the lease in the same step;</li>
 *     <li>on a shutdown {@link #release()} gives the leadership back, so a standby takes over at
 *         once.</li>
 * </ol>
 *
 * <p><b>The token</b>: every process has its own token, and every operation that touches the lock
 * checks it. A process can therefore never renew or release the lock of another one: when the
 * leadership has been taken over, the old leader notices it on its next {@link #verify()} and
 * stops capturing.
 *
 * <p><b>The lease</b>: the key expires when it is not renewed, so a crashed leader releases the
 * leadership without any cleanup. The failover of the election is consequently bounded by the
 * lease ({@code lease-ms}, 10 seconds by default) plus the retry interval of the standby - it is
 * in the same range as the failover of the ZooKeeper backend, which waits for the session to
 * expire.
 *
 * <p><b>The correctness does not depend on the delay</b>: the offset storage fences the writes of
 * the old leader (the epoch of the term is checked on every write), so a leader that was replaced
 * can never overwrite the offset of the new one, even if it keeps capturing for a moment.
 */
public class RedisLeaderElector implements LeaderElector {

    private static final Logger LOG = Logger.getLogger(RedisLeaderElector.class.getName());

    /**
     * The script that renews the lease of the leader.
     *
     * <p>It checks that the key still holds the token of this process and renews the lease in the
     * same step, so that no other candidate can take the lock in between. It returns {@code 1}
     * when the leadership is held and {@code 0} when it is lost.
     */
    private static final String VERIFY_SCRIPT = "if redis.call('GET', KEYS[1]) == ARGV[1] then "
            + "redis.call('PEXPIRE', KEYS[1], ARGV[2]) "
            + "return 1 "
            + "end "
            + "return 0";

    /**
     * The script that gives the leadership back.
     *
     * <p>Only the owner of the lock can delete it: a process that lost the leadership does not
     * touch the lock of the new leader.
     */
    private static final String RELEASE_SCRIPT = "if redis.call('GET', KEYS[1]) == ARGV[1] then "
            + "return redis.call('DEL', KEYS[1]) "
            + "end "
            + "return 0";

    private final JedisPool pool;

    /**
     * The key of the lock.
     */
    private final String key;

    /**
     * The identity of the place where the lock lives: the address of the Redis and the namespace of
     * its keys. The offset storage checks the lock only when it lives there as well.
     */
    private final String instance;

    /**
     * The lease of the lock (ms).
     */
    private final long leaseMs;

    /**
     * The token of this process: it identifies the owner of the lock.
     */
    private final String token;

    private volatile boolean leader;

    /**
     * @param pool    the connection pool
     * @param key     the key of the lock
     * @param leaseMs the lease of the lock (ms)
     */
    public RedisLeaderElector(JedisPool pool, String key, long leaseMs) {
        this(pool, key, "", leaseMs);
    }

    /**
     * @param pool     the connection pool
     * @param key      the key of the lock
     * @param instance the identity of the place where the lock lives
     * @param leaseMs  the lease of the lock (ms)
     */
    public RedisLeaderElector(JedisPool pool, String key, String instance, long leaseMs) {
        this.pool = pool;
        this.key = key;
        this.instance = instance;
        this.leaseMs = leaseMs;
        this.token = UUID.randomUUID().toString();
    }

    /**
     * Tries to take the leadership, without waiting.
     *
     * @return {@code true} when this process is the leader now
     */
    @Override
    public synchronized boolean tryAcquire() {
        try (Jedis jedis = pool.getResource()) {
            String reply = jedis.set(key, token, SetParams.setParams().nx().px(leaseMs));
            boolean acquired = "OK".equalsIgnoreCase(reply);
            this.leader = acquired;
            if (acquired) {
                // The lock is taken: the capture takes over (it reads the offset of the storage
                // and it connects to the source). The leadership is acquired when the term of
                // the storage is taken, and the capture says so then.
                LOG.info("The lock of the election was taken: " + key + " (the lease is " + leaseMs
                        + "ms), the capture takes over");
            }
            return acquired;
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to acquire the leadership of " + key + ": " + e.getMessage());
            this.leader = false;
            return false;
        }
    }

    /**
     * Checks that the leadership is still held by this process and renews its lease.
     *
     * @return {@code true} when this process still holds the leadership
     */
    @Override
    public synchronized boolean verify() {
        if (!this.leader) {
            return false;
        }
        long result;
        try (Jedis jedis = pool.getResource()) {
            result = (Long) jedis.eval(VERIFY_SCRIPT, List.of(key), List.of(token, String.valueOf(leaseMs)));
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Failed to verify the leadership of " + key + ": " + e.getMessage());
            this.leader = false;
            return false;
        }
        if (result != 1L) {
            this.leader = false;
            LOG.warning("The leadership of " + key + " has been taken over by another candidate");
            return false;
        }
        return true;
    }

    /**
     * Gives the leadership back (a standby can take over at once).
     */
    @Override
    public synchronized void release() {
        boolean held = this.leader;
        this.leader = false;
        try (Jedis jedis = pool.getResource()) {
            jedis.eval(RELEASE_SCRIPT, List.of(key), List.of(token));
            if (held) {
                LOG.info("Released the leadership of " + key);
            }
        } catch (Exception e) {
            LOG.log(Level.FINE, "Failed to release the leadership of " + key + ": " + e.getMessage(), e);
        }
    }

    /**
     * @return whether this process currently holds the leadership
     */
    @Override
    public boolean isLeader() {
        return this.leader;
    }

    /**
     * @return the type of the election
     */
    @Override
    public String type() {
        return "redis";
    }

    /**
     * The lock of this election: the key of the lock holds the token of the owner, so the offset
     * storage can check it in the same script that takes the fencing token of a term.
     *
     * @return the lock of this election
     */
    @Override
    public LeadershipLock lock() {
        return new LeadershipLock("redis", instance, key, token);
    }

    /**
     * @return the key of the lock
     */
    public String lockKey() {
        return key;
    }

    /**
     * @return the lease of the lock (ms)
     */
    @Override
    public long leaseMs() {
        return leaseMs;
    }

    @Override
    public void close() {
        release();
        pool.close();
    }
}
