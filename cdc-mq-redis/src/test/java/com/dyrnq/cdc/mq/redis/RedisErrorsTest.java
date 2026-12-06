package com.dyrnq.cdc.mq.redis;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.exceptions.JedisAccessControlException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * The failures of Redis that a retry cannot fix.
 *
 * <p>The client of Redis does not keep the code of the error apart: the message of the reply of
 * the server starts with it. The credentials are the exception - the client throws a
 * {@link JedisAccessControlException} for them.
 */
class RedisErrorsTest {

    @Test
    @DisplayName("the credentials that are refused are permanent")
    void theCredentialsThatAreRefusedArePermanent() {
        assertTrue(
                RedisErrors.isPermanent(new JedisAccessControlException(
                        "WRONGPASS invalid username-password pair or user is disabled.")),
                "the refused credentials are not permanent");
        assertTrue(
                RedisErrors.isPermanent(new JedisAccessControlException("NOAUTH Authentication required.")),
                "the missing credentials are not permanent");
        assertTrue(
                RedisErrors.isPermanent(new JedisAccessControlException("NOPERM this user has no permissions")),
                "the missing permission is not permanent");
    }

    @Test
    @DisplayName("a key of another type is permanent")
    void aKeyOfAnotherTypeIsPermanent() {
        assertTrue(
                RedisErrors.isPermanent(
                        new JedisDataException("WRONGTYPE Operation against a key holding the wrong kind of value")),
                "the key of another type is not permanent");
    }

    @Test
    @DisplayName("a read only replica is permanent")
    void aReadOnlyReplicaIsPermanent() {
        assertTrue(
                RedisErrors.isPermanent(
                        new JedisDataException("READONLY You can't write against a read only replica.")),
                "the read only replica is not permanent");
    }

    @Test
    @DisplayName("a server that is not there is not permanent")
    void aServerThatIsNotThereIsNotPermanent() {
        assertFalse(
                RedisErrors.isPermanent(new JedisConnectionException("Connection refused")),
                "the server that is not there is permanent");
    }

    @Test
    @DisplayName("a server that is out of memory is not permanent")
    void aServerThatIsOutOfMemoryIsNotPermanent() {
        assertFalse(
                RedisErrors.isPermanent(
                        new JedisDataException("OOM command not allowed when used memory > 'maxmemory'.")),
                "the server that is out of memory is permanent");
    }

    @Test
    @DisplayName("the failure of a command that is refused is permanent, even when it is wrapped")
    void theFailureOfACommandThatIsRefusedIsPermanentEvenWhenItIsWrapped() {
        JedisDataException cause =
                new JedisDataException("WRONGTYPE Operation against a key holding the wrong kind of value");
        assertTrue(
                RedisErrors.isPermanent(new IllegalStateException("failed to write the messages into Redis", cause)),
                "the wrapped failure is not permanent");
    }
}
