package com.dyrnq.cdc.ha.zookeeper.election;

import java.util.List;
import org.apache.zookeeper.data.ACL;
import com.dyrnq.cdc.ha.zookeeper.ZkAcls;
import com.dyrnq.cdc.ha.zookeeper.ZkClients;
import com.dyrnq.cdc.ha.zookeeper.ZkOptions;
import com.dyrnq.cdc.ha.zookeeper.ZkPaths;
import com.dyrnq.cdc.spi.ha.LeaderElector;
import com.dyrnq.cdc.spi.ha.LeaderElectorContext;
import com.dyrnq.cdc.spi.ha.LeaderElectorProvider;

/**
 * Provider of the leader election that uses the ephemeral nodes of ZooKeeper.
 *
 * <p>Options:
 * <ul>
 *     <li>{@code connect} — the connection string of the ensemble, comma separated for more than
 *         one server (default {@code 127.0.0.1:2181})</li>
 *     <li>{@code session-timeout-ms} — how long a session survives without a heartbeat; it bounds
 *         the failover of the election (default {@code 10000})</li>
 *     <li>{@code connection-timeout-ms} — how long an operation waits for the connection
 *         (default {@code 5000})</li>
 *     <li>{@code retry-base-ms} — the base of the exponential backoff between two attempts
 *         (default {@code 1000})</li>
 *     <li>{@code retry-max-attempts} — how many times an operation is retried (default {@code 5})</li>
 *     <li>{@code username} — the user of the digest authentication; it has to be set together with
 *         {@code auth}</li>
 *     <li>{@code auth} — the password of the user; the credential of the digest authentication is
 *         {@code username:auth}</li>
 *     <li>{@code acl} — the ACL of the nodes of the backend, e.g. {@code auth:cdc:cdrwa}; when it
 *         is not set, the ACL is derived from the credential (the user of the credential gets all
 *         the permissions), and without a credential the nodes are open to everyone</li>
 *     <li>{@code tls} — whether the connection to the ensemble is encrypted</li>
 *     <li>{@code tls-ca-file} — the PEM file of the certificate of the authority</li>
 *     <li>{@code tls-cert-file} — the PEM file of the certificate of the client, for a mutual TLS</li>
 *     <li>{@code tls-key-file} — the PEM file of the private key of the client (PKCS#8), for a
 *         mutual TLS</li>
 *     <li>{@code tls-verify-hostname} — whether the name of the host has to match the certificate
 *         of the server</li>
 * </ul>
 *
 * <p>The root of the election is not an option: it is the name of the lock
 * ({@code cdc.capture.ha.lock-name}), which is the contract level name of the resource that is
 * competed for.
 */
public class ZkLeaderElectorProvider implements LeaderElectorProvider {

    /**
     * The type of the election in the configuration.
     */
    public static final String TYPE = "zookeeper";

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public LeaderElector create(LeaderElectorContext context) {
        ZkOptions zkOptions = ZkOptions.from(context.options());
        String path = ZkPaths.electionPath(context.lockName());
        List<ACL> acl = ZkAcls.of(zkOptions);
        return new ZkLeaderElector(
                ZkClients.create(zkOptions, acl),
                path,
                context.sourceId(),
                acl,
                zkOptions.connect(),
                zkOptions.sessionTimeoutMs());
    }
}
