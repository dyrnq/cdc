package com.dyrnq.cdc.mq.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.protocol.RemotingCommand;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Tests of the hook of the ACL of RocketMQ.
 *
 * <p>The jar that holds the hook of RocketMQ is not a dependency of this add-on, so the hook is
 * built out of the class that the deployment names. The classes of the test stand for the ones of
 * the deployment: they cover the three ways the credentials can reach the hook.
 */
class RocketMqAclTest {

    private static RocketMqOptions options(Map<String, String> values) {
        return new RocketMqOptions(SpiOptions.of(values));
    }

    @Test
    @DisplayName("without credentials there is no hook")
    void withoutCredentialsThereIsNoHook() {
        assertNull(RocketMqAcl.build(options(Map.of())));
    }

    @Test
    @DisplayName("the hook is built with the access key and the secret key")
    void theHookIsBuiltWithTheCredentials() {
        RPCHook hook = RocketMqAcl.build(options(Map.of(
                "acl-access-key", "AK",
                "acl-secret-key", "SK",
                "acl-hook-class", TwoArgumentHook.class.getName())));
        TwoArgumentHook typed = assertInstanceOf(TwoArgumentHook.class, hook);
        assertEquals("AK", typed.accessKey);
        assertEquals("SK", typed.secretKey);
    }

    @Test
    @DisplayName("the hook is built from a single argument that holds the credentials")
    void theHookIsBuiltFromASingleArgument() {
        // This is the shape of the hook that RocketMQ ships with: it takes the credentials
        // wrapped in an object of its own.
        RPCHook hook = RocketMqAcl.build(options(Map.of(
                "acl-access-key", "AK",
                "acl-secret-key", "SK",
                "acl-hook-class", CredentialsHook.class.getName())));
        CredentialsHook typed = assertInstanceOf(CredentialsHook.class, hook);
        assertEquals("AK", typed.credentials.accessKey);
        assertEquals("SK", typed.credentials.secretKey);
    }

    @Test
    @DisplayName("the hook is built without arguments and gets the credentials from its setters")
    void theHookIsBuiltFromItsSetters() {
        RPCHook hook = RocketMqAcl.build(options(Map.of(
                "acl-access-key", "AK",
                "acl-secret-key", "SK",
                "acl-hook-class", SetterHook.class.getName())));
        SetterHook typed = assertInstanceOf(SetterHook.class, hook);
        assertEquals("AK", typed.accessKey);
        assertEquals("SK", typed.secretKey);
    }

    @Test
    @DisplayName("a hook that is not on the classpath is reported")
    void aHookThatIsNotOnTheClasspathIsReported() {
        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> RocketMqAcl.build(options(Map.of("acl-hook-class", "com.example.NoSuchHook"))));
        assertTrue(e.getMessage().contains("lib/"), e.getMessage());
    }

    @Test
    @DisplayName("a class that is not a hook is refused")
    void aClassThatIsNotAHookIsRefused() {
        IllegalStateException e = assertThrows(
                IllegalStateException.class,
                () -> RocketMqAcl.build(options(Map.of("acl-hook-class", "java.lang.String"))));
        assertTrue(e.getMessage().contains("RPCHook"), e.getMessage());
    }

    /**
     * The credentials of the ACL.
     */
    public static final class Credentials {

        private final String accessKey;

        private final String secretKey;

        public Credentials(String accessKey, String secretKey) {
            this.accessKey = accessKey;
            this.secretKey = secretKey;
        }
    }

    /**
     * A hook that takes the two strings.
     */
    public static final class TwoArgumentHook implements RPCHook {

        private final String accessKey;

        private final String secretKey;

        public TwoArgumentHook(String accessKey, String secretKey) {
            this.accessKey = accessKey;
            this.secretKey = secretKey;
        }

        @Override
        public void doBeforeRequest(String addr, RemotingCommand request) {}

        @Override
        public void doAfterResponse(String addr, RemotingCommand request, RemotingCommand response) {}
    }

    /**
     * A hook that takes the credentials wrapped in an object of its own.
     */
    public static final class CredentialsHook implements RPCHook {

        private final Credentials credentials;

        public CredentialsHook(Credentials credentials) {
            this.credentials = credentials;
        }

        @Override
        public void doBeforeRequest(String addr, RemotingCommand request) {}

        @Override
        public void doAfterResponse(String addr, RemotingCommand request, RemotingCommand response) {}
    }

    /**
     * A hook that takes no argument and gets the credentials from its setters.
     */
    public static final class SetterHook implements RPCHook {

        private String accessKey = "";

        private String secretKey = "";

        public SetterHook() {}

        public void setAccessKey(String accessKey) {
            this.accessKey = accessKey;
        }

        public void setSecretKey(String secretKey) {
            this.secretKey = secretKey;
        }

        @Override
        public void doBeforeRequest(String addr, RemotingCommand request) {}

        @Override
        public void doAfterResponse(String addr, RemotingCommand request, RemotingCommand response) {}
    }
}
