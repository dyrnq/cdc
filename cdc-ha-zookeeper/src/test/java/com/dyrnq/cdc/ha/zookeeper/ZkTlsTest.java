package com.dyrnq.cdc.ha.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.zookeeper.client.ZKClientConfig;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.dyrnq.cdc.spi.SpiOptions;

/**
 * Unit tests of {@link ZkTls}, the TLS of the connection to the ensemble.
 *
 * <p>They do not need an ensemble: they check the configuration that the client of ZooKeeper is
 * given, which is where the TLS of the connection is decided.
 */
class ZkTlsTest {

    /**
     * The password of the keystore that the test generates; it is a throwaway.
     */
    private static final String PASSWORD = "changeit";

    /**
     * The directory of the material that the test generates.
     */
    @TempDir
    static Path directory;

    /**
     * The certificate of the client, in the PEM form.
     */
    private static Path certificate;

    /**
     * The private key of the client, in the PEM form.
     */
    private static Path key;

    /**
     * Whether the material could be generated; the test is skipped when the keytool of the JDK is
     * not there.
     */
    private static boolean generated;

    @BeforeAll
    static void generateTheMaterial() throws Exception {
        Path keystore = directory.resolve("client.p12");
        generated = keytool(
                "-genkeypair",
                "-alias",
                "cdc",
                "-keyalg",
                "RSA",
                "-keysize",
                "2048",
                "-validity",
                "1",
                "-dname",
                "CN=cdc-client",
                "-keystore",
                keystore.toString(),
                "-storetype",
                "PKCS12",
                "-storepass",
                PASSWORD,
                "-keypass",
                PASSWORD);
        if (!generated) {
            return;
        }
        certificate = directory.resolve("client.pem");
        key = directory.resolve("client-key.pem");
        generated = writePem(keystore, certificate, key);
    }

    @Test
    @DisplayName("the client of the ensemble is configured for TLS")
    void theClientIsConfiguredForTls() {
        ZKClientConfig config = new ZKClientConfig();
        try (ZkTls tls = ZkTls.enable(options())) {
            tls.apply(config);
        }

        assertEquals("true", config.getProperty(ZKClientConfig.SECURE_CLIENT));
        // the socket of the client has to be the one that supports TLS
        assertEquals(
                "org.apache.zookeeper.ClientCnxnSocketNetty",
                config.getProperty(ZKClientConfig.ZOOKEEPER_CLIENT_CNXN_SOCKET));
        assertNotNull(config.getProperty("zookeeper.ssl.trustStore.location"));
        assertEquals("PKCS12", config.getProperty("zookeeper.ssl.trustStore.type"));
        assertNotNull(config.getProperty("zookeeper.ssl.trustStore.password"));
    }

    @Test
    @DisplayName("the name of the host is verified by default")
    void theNameOfTheHostIsVerified() {
        ZKClientConfig config = new ZKClientConfig();
        try (ZkTls tls = ZkTls.enable(options())) {
            tls.apply(config);
        }
        assertEquals("true", config.getProperty("zookeeper.ssl.hostnameVerification"));
    }

    @Test
    @DisplayName("the name of the host is not verified when the deployment does not want it")
    void theNameOfTheHostIsNotVerified() {
        ZKClientConfig config = new ZKClientConfig();
        try (ZkTls tls = ZkTls.enable(options("tls-verify-hostname", "false"))) {
            tls.apply(config);
        }
        assertEquals("false", config.getProperty("zookeeper.ssl.hostnameVerification"));
    }

    @Test
    @DisplayName("there is no keystore of the client without a certificate")
    void withoutACertificateThereIsNoKeystore() {
        ZKClientConfig config = new ZKClientConfig();
        try (ZkTls tls = ZkTls.enable(options())) {
            tls.apply(config);
        }
        assertNull(config.getProperty("zookeeper.ssl.keyStore.location"));
    }

    @Test
    @DisplayName("the certificate of the client is written as a keystore")
    void theCertificateOfTheClientIsWritten() throws Exception {
        Assumptions.assumeTrue(generated, "the material could not be generated, skipping");

        ZKClientConfig config = new ZKClientConfig();
        Path location;
        try (ZkTls tls =
                ZkTls.enable(options("tls-cert-file", certificate.toString(), "tls-key-file", key.toString()))) {
            tls.apply(config);
            location = Path.of(config.getProperty("zookeeper.ssl.keyStore.location"));
            assertTrue(Files.exists(location), "the keystore of the client was not written");
            assertEquals("PKCS12", config.getProperty("zookeeper.ssl.keyStore.type"));
            assertNotNull(config.getProperty("zookeeper.ssl.keyStore.password"));

            // the keystore holds the key of the client
            KeyStore store = KeyStore.getInstance("PKCS12");
            try (var in = Files.newInputStream(location)) {
                store.load(
                        in,
                        config.getProperty("zookeeper.ssl.keyStore.password").toCharArray());
            }
            assertTrue(store.aliases().hasMoreElements(), "the keystore does not hold the key of the client");
        }
    }

    /**
     * @param keyValues the options, as pairs
     * @return the options of the backend
     */
    private static ZkOptions options(String... keyValues) {
        Map<String, String> map = new java.util.LinkedHashMap<>();
        map.put("connect", "127.0.0.1:2181");
        map.put("tls", "true");
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return ZkOptions.from(SpiOptions.of(map));
    }

    /**
     * Writes the certificate and the private key of a keystore as PEM files.
     *
     * @param keystore   the keystore
     * @param certificate the file of the certificate
     * @param key         the file of the private key
     * @return whether the files could be written
     */
    private static boolean writePem(Path keystore, Path certificate, Path key) {
        try {
            KeyStore store = KeyStore.getInstance("PKCS12");
            try (var in = Files.newInputStream(keystore)) {
                store.load(in, PASSWORD.toCharArray());
            }
            Certificate cert = store.getCertificate("cdc");
            Files.writeString(
                    certificate,
                    "-----BEGIN CERTIFICATE-----\n"
                            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(cert.getEncoded())
                            + "\n-----END CERTIFICATE-----\n");
            Files.writeString(
                    key,
                    "-----BEGIN PRIVATE KEY-----\n"
                            + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                    .encodeToString(store.getKey("cdc", PASSWORD.toCharArray())
                                            .getEncoded())
                            + "\n-----END PRIVATE KEY-----\n");
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Runs the keytool of the JDK.
     *
     * @param arguments the arguments of the command
     * @return whether the command succeeded
     */
    private static boolean keytool(String... arguments) {
        Path tool = Path.of(System.getProperty("java.home"), "bin", "keytool");
        if (!Files.isExecutable(tool)) {
            return false;
        }
        try {
            List<String> command = new ArrayList<>();
            command.add(tool.toString());
            command.addAll(List.of(arguments));
            Process process = new ProcessBuilder(command)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            process.getOutputStream().close();
            if (!process.waitFor(60, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                return false;
            }
            return process.exitValue() == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
