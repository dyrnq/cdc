package com.dyrnq.cdc.ha.zookeeper;

import java.io.File;
import java.net.InetSocketAddress;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

/**
 * A ZooKeeper ensemble that runs inside the test.
 *
 * <p>The tests of the fencing of the offset need a real ensemble: what they check is the
 * behaviour of the server (the transactions, the versions of the data, the nodes that are gone),
 * not the behaviour of the client. An ensemble that runs in the test makes the tests run
 * everywhere: a build that has no ensemble at hand does not skip them.
 */
public final class EmbeddedZooKeeper implements AutoCloseable {

    /**
     * The server of the ensemble.
     */
    private final ZooKeeperServer server;

    /**
     * The factory that listens for the clients.
     */
    private final NIOServerCnxnFactory factory;

    /**
     * The connection string of the ensemble.
     */
    private final String connect;

    private EmbeddedZooKeeper(ZooKeeperServer server, NIOServerCnxnFactory factory, String connect) {
        this.server = server;
        this.factory = factory;
        this.connect = connect;
    }

    /**
     * Starts an ensemble that listens on a free port of the loopback.
     *
     * @param directory the directory of the data of the ensemble
     * @return the ensemble
     * @throws Exception when the ensemble cannot be started
     */
    public static EmbeddedZooKeeper start(File directory) throws Exception {
        ZooKeeperServer server = new ZooKeeperServer(new File(directory, "snap"), new File(directory, "log"), 2000);
        NIOServerCnxnFactory factory = new NIOServerCnxnFactory();
        factory.configure(new InetSocketAddress("127.0.0.1", 0), 100, 100, false);
        factory.startup(server, true);
        return new EmbeddedZooKeeper(server, factory, "127.0.0.1:" + factory.getLocalPort());
    }

    /**
     * @return the connection string of the ensemble
     */
    public String connect() {
        return connect;
    }

    @Override
    public void close() {
        try {
            factory.shutdown();
        } catch (Exception e) {
            // the test is over: a failure of the shutdown does not matter
        }
        server.shutdown();
    }
}
