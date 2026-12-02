package com.dyrnq.cdc.mq.rocketmq;

import java.lang.reflect.Constructor;
import org.apache.rocketmq.remoting.RPCHook;

/**
 * The hook of the ACL of RocketMQ.
 *
 * <p>The ACL of RocketMQ lives in the {@code rocketmq-acl} jar, which is not a dependency of this
 * add-on (the jar is not published for the version of the client that is used here): the
 * deployment that needs the ACL drops the jar into the {@code lib/} directory of the
 * application and names the class of the hook with the option {@code acl-hook-class}.
 *
 * <p>The class of the hook is instantiated with the access key and the secret key. The first of
 * these that fits is used:
 * <ol>
 *     <li>a constructor with the two strings;</li>
 *     <li>a constructor with a single argument whose type has a constructor with the two strings
 *         (that is how {@code AclClientRPCHook} takes its {@code SessionCredentials});</li>
 *     <li>a constructor without arguments, followed by {@code setAccessKey} and
 *         {@code setSecretKey} when the class has them.</li>
 * </ol>
 */
final class RocketMqAcl {

    /**
     * The class of the hook that RocketMQ ships with.
     */
    static final String DEFAULT_HOOK = "org.apache.rocketmq.acl.common.AclClientRPCHook";

    private RocketMqAcl() {}

    /**
     * Build the hook of the ACL.
     *
     * @param options the options of the implementation
     * @return the hook, {@code null} when the ACL is not configured
     */
    static RPCHook build(RocketMqOptions options) {
        String className = options.aclHookClass();
        String accessKey = options.aclAccessKey();
        String secretKey = options.aclSecretKey();
        if (className.isEmpty() && accessKey.isEmpty() && secretKey.isEmpty()) {
            // the ACL is off
            return null;
        }
        if (className.isEmpty()) {
            className = DEFAULT_HOOK;
        }
        Class<?> type;
        try {
            type = Class.forName(className);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "The class of the ACL hook " + className + " is not on the classpath:"
                            + " drop the rocketmq-acl jar into the lib/ directory of the application",
                    e);
        }
        if (!RPCHook.class.isAssignableFrom(type)) {
            throw new IllegalStateException(
                    "The class of the ACL hook " + className + " does not implement " + RPCHook.class.getName());
        }
        return (RPCHook) instantiate(type, accessKey, secretKey);
    }

    /**
     * Instantiate the class of the hook.
     *
     * @param type      the class of the hook
     * @param accessKey the access key
     * @param secretKey the secret key
     * @return the hook
     */
    private static Object instantiate(Class<?> type, String accessKey, String secretKey) {
        try {
            return type.getConstructor(String.class, String.class).newInstance(accessKey, secretKey);
        } catch (NoSuchMethodException e) {
            // the hook does not take the two strings, the other ways are tried
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "Failed to create the ACL hook " + type.getName() + ": " + e.getMessage(), e);
        }
        for (Constructor<?> constructor : type.getConstructors()) {
            Class<?>[] parameters = constructor.getParameterTypes();
            if (parameters.length != 1) {
                continue;
            }
            try {
                Constructor<?> credentials = parameters[0].getConstructor(String.class, String.class);
                return constructor.newInstance(credentials.newInstance(accessKey, secretKey));
            } catch (ReflectiveOperationException e) {
                // the next constructor is tried
            }
        }
        try {
            Object hook = type.getConstructor().newInstance();
            set(hook, "setAccessKey", accessKey);
            set(hook, "setSecretKey", secretKey);
            return hook;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "The class of the ACL hook " + type.getName() + " has no constructor"
                            + " that takes the access key and the secret key",
                    e);
        }
    }

    /**
     * Call a setter of the hook, when it has one.
     *
     * @param hook  the hook
     * @param name  the name of the setter
     * @param value the value
     */
    private static void set(Object hook, String name, String value) {
        try {
            hook.getClass().getMethod(name, String.class).invoke(hook, value);
        } catch (ReflectiveOperationException e) {
            // the hook does not have the setter, it gets the credentials another way
        }
    }
}
