package com.dyrnq.cdc.ha.zookeeper;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.utils.ConfigurableZookeeperFactory;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.data.ACL;

/**
 * The client of the ensemble.
 *
 * <p>The client is configured with the security of the connection:
 *
 * <ul>
 *     <li>the <b>authentication</b>: the credential of the digest scheme is handed over to the
 *         client, so that the server knows who the client is;</li>
 *     <li>the <b>ACL</b>: the provider of the ACL of Curator gives every node that the client
 *         creates the ACL of the backend, the parents included (without it, the parents would be
 *         created open to everyone);</li>
 *     <li>the <b>TLS</b>: the configuration of the client carries the keystore files and the
 *         properties that turn the connection into an encrypted one.</li>
 * </ul>
 */
public final class ZkClients {

    private ZkClients() {}

    /**
     * Creates a client of the ensemble.
     *
     * <p>The client is not connected here: {@code start()} only starts the background threads,
     * the connection is established in the background. The first operation waits for it (up to the
     * connection timeout) and fails when the ensemble is not reachable, which keeps the behaviour
     * of the two implementations the same as the one of the MySQL ones.
     *
     * @param options the options of the backend
     * @return the client
     * @throws IllegalArgumentException when the options are not usable
     * @throws IllegalStateException    when the TLS cannot be set up
     */
    public static CuratorFramework create(ZkOptions options) {
        return create(options, ZkAcls.of(options));
    }

    /**
     * Creates a client of the ensemble with a known ACL.
     *
     * @param options the options of the backend
     * @param acl     the ACL of the nodes that the client creates
     * @return the client
     * @throws IllegalArgumentException when the options are not usable
     * @throws IllegalStateException    when the TLS cannot be set up
     */
    public static CuratorFramework create(ZkOptions options, List<ACL> acl) {
        RetryPolicy retry = new ExponentialBackoffRetry(options.retryBaseMs(), options.retryMaxAttempts());
        CuratorFrameworkFactory.Builder builder = CuratorFrameworkFactory.builder()
                .connectString(options.connect())
                .sessionTimeoutMs(options.sessionTimeoutMs())
                .connectionTimeoutMs(options.connectionTimeoutMs())
                .retryPolicy(retry)
                .aclProvider(new ZkAclProvider(acl));
        String credential = options.credential();
        if (credential != null) {
            // The credential of the digest scheme: the server checks it and turns it into the
            // identity of the client, which the ACL of the nodes is bound to.
            builder.authorization("digest", credential.getBytes(StandardCharsets.UTF_8));
        }
        if (options.tls()) {
            ZKClientConfig config = new ZKClientConfig();
            ZkTls.enable(options).apply(config);
            // The factory of Curator builds the client of ZooKeeper with the configuration of the
            // client: the default one ignores it, and the TLS would be silently ignored too.
            builder.zkClientConfig(config).zookeeperFactory(new ConfigurableZookeeperFactory());
        }
        CuratorFramework client = builder.build();
        client.start();
        return client;
    }
}
