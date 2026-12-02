package com.dyrnq.cdc.ha.zookeeper;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.zookeeper.client.ZKClientConfig;
import com.dyrnq.cdc.tls.TlsFiles;
import com.dyrnq.cdc.tls.TlsMaterial;

/**
 * The TLS of the connection to the ensemble.
 *
 * <p><b>Why the key material is written to the disk</b>: the client of ZooKeeper only accepts the
 * key material as files (a keystore and a truststore, read with the properties
 * {@code zookeeper.ssl.keyStore.location} and {@code zookeeper.ssl.trustStore.location}); it knows
 * nothing about an {@code SSLContext}. The material is therefore written as two PKCS#12 files in a
 * temporary directory that only the user of the process can read, and that is removed when the
 * process stops. The private key of the client is on the disk for as long as the process runs.
 *
 * <p><b>The configuration is per client</b>: the properties are set on the {@link ZKClientConfig}
 * of the client, not on the system properties of the JVM, so two clients of the same process (the
 * offset storage and the election) cannot interfere with each other.
 *
 * <p><b>The name of the host is verified</b> by the client of ZooKeeper itself (the endpoint
 * identification of the TLS); it can be turned off with
 * {@code zookeeper.ssl.hostnameVerification=false}.
 */
public final class ZkTls implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(ZkTls.class.getName());

    /**
     * The socket of the client of ZooKeeper that supports TLS.
     */
    private static final String NETTY_SOCKET = "org.apache.zookeeper.ClientCnxnSocketNetty";

    /**
     * The type of the keystore files.
     */
    private static final String STORE_TYPE = "PKCS12";

    private final Path directory;

    private final TlsFiles files;

    private final boolean verifyHostname;

    private ZkTls(Path directory, TlsFiles files, boolean verifyHostname) {
        this.directory = directory;
        this.files = files;
        this.verifyHostname = verifyHostname;
    }

    /**
     * Builds the TLS of the connection and writes the keystore files.
     *
     * @param options the options of the backend
     * @return the TLS
     * @throws IllegalStateException when the keystore files cannot be written
     */
    public static ZkTls enable(ZkOptions options) {
        TlsMaterial material = TlsMaterial.of(
                options.tlsCaFile(), options.tlsCertFile(), options.tlsKeyFile(), options.tlsVerifyHostname());
        try {
            Path directory = Files.createTempDirectory("cdc-zk-tls-");
            TlsFiles files = material.writeTo(directory);
            ZkTls tls = new ZkTls(directory, files, options.tlsVerifyHostname());
            // The files have to outlive the client: it reads them again on every reconnection.
            // They are removed when the process stops.
            Runtime.getRuntime().addShutdownHook(new Thread(tls::close, "cdc-zk-tls-cleanup"));
            return tls;
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed to write the keystore files of the TLS of the ZooKeeper backend: " + e.getMessage(), e);
        }
    }

    /**
     * Applies the TLS to the configuration of a client.
     *
     * @param config the configuration of the client
     */
    public void apply(ZKClientConfig config) {
        config.setProperty(ZKClientConfig.SECURE_CLIENT, "true");
        // The socket of the client has to be the one that supports TLS
        config.setProperty(ZKClientConfig.ZOOKEEPER_CLIENT_CNXN_SOCKET, NETTY_SOCKET);
        config.setProperty("zookeeper.ssl.hostnameVerification", Boolean.toString(verifyHostname));
        if (files.hasKeyStore()) {
            config.setProperty(
                    "zookeeper.ssl.keyStore.location", files.keyStore().toString());
            config.setProperty("zookeeper.ssl.keyStore.password", files.keyStorePassword());
            config.setProperty("zookeeper.ssl.keyStore.type", STORE_TYPE);
        }
        config.setProperty(
                "zookeeper.ssl.trustStore.location", files.trustStore().toString());
        config.setProperty("zookeeper.ssl.trustStore.password", files.trustStorePassword());
        config.setProperty("zookeeper.ssl.trustStore.type", STORE_TYPE);
    }

    /**
     * @return the directory that holds the keystore files
     */
    public Path directory() {
        return directory;
    }

    @Override
    public void close() {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
            for (Path entry : entries) {
                Files.deleteIfExists(entry);
            }
        } catch (IOException e) {
            LOG.log(Level.FINE, "Failed to delete the keystore files of the TLS: " + e.getMessage(), e);
        }
        try {
            Files.deleteIfExists(directory);
        } catch (IOException e) {
            LOG.log(
                    Level.FINE,
                    "Failed to delete the directory of the keystore files of the TLS: " + e.getMessage(),
                    e);
        }
    }
}
