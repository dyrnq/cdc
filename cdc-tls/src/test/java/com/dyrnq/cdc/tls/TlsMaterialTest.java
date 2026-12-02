package com.dyrnq.cdc.tls;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests of {@link TlsMaterial}: the material of a connection is built out of the files of the
 * deployment and it is what a client needs to talk to a TLS server.
 */
class TlsMaterialTest {

    /**
     * The password of the keystore that the test generates; it is a throwaway.
     */
    private static final String PASSWORD = "changeit";

    /**
     * The directory of the keystore and of the certificate that the test generates.
     */
    @TempDir
    static Path directory;

    /**
     * The certificate of the test server, in the PEM form.
     */
    private static Path certificate;

    /**
     * The keystore of the test server.
     */
    private static Path keystore;

    /**
     * Whether the certificate could be generated; the test is skipped when the keytool of the
     * JDK is not there.
     */
    private static boolean generated;

    @BeforeAll
    static void generateTheCertificate() throws Exception {
        certificate = directory.resolve("server.pem");
        keystore = directory.resolve("server.p12");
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
                "CN=localhost",
                "-ext",
                "SAN=dns:localhost,ip:127.0.0.1",
                "-keystore",
                keystore.toString(),
                "-storetype",
                "PKCS12",
                "-storepass",
                PASSWORD,
                "-keypass",
                PASSWORD);
        generated = generated
                && keytool(
                        "-exportcert",
                        "-rfc",
                        "-alias",
                        "cdc",
                        "-keystore",
                        keystore.toString(),
                        "-storepass",
                        PASSWORD,
                        "-file",
                        certificate.toString());
    }

    @AfterAll
    static void removeTheFiles() throws IOException {
        if (certificate != null) {
            Files.deleteIfExists(certificate);
        }
        if (keystore != null) {
            Files.deleteIfExists(keystore);
        }
    }

    /**
     * Runs the keytool of the JDK.
     *
     * @param arguments the arguments of the command
     * @return whether the command succeeded
     */
    private static boolean keytool(String... arguments) {
        String javaHome = System.getProperty("java.home");
        Path tool = Path.of(javaHome, "bin", "keytool");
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

    @Test
    @DisplayName("without a certificate the truststore of the JVM is used")
    void withoutACertificateTheTruststoreOfTheJvmIsUsed() {
        TlsMaterial material = TlsMaterial.of(null, null, null, true);
        assertNotNull(material.socketFactory());
        // The endpoint identification is what checks the name of the host against the
        // certificate of the server
        assertEquals("HTTPS", material.parameters().getEndpointIdentificationAlgorithm());
    }

    @Test
    @DisplayName("the name of the host is not checked when the deployment does not want it")
    void theNameOfTheHostIsNotCheckedWhenTheDeploymentDoesNotWantIt() {
        TlsMaterial material = TlsMaterial.of(null, null, null, false);
        assertNull(material.parameters().getEndpointIdentificationAlgorithm());
    }

    @Test
    @DisplayName("a client certificate without its private key is refused")
    void aClientCertificateWithoutItsPrivateKeyIsRefused() {
        IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class, () -> TlsMaterial.of(null, "/etc/cdc/client.pem", null, true));
        assertTrue(e.getMessage().contains("tls-key-file"), e.getMessage());
    }

    @Test
    @DisplayName("a certificate that cannot be read is refused")
    void aCertificateThatCannotBeReadIsRefused() {
        assertThrows(
                IllegalStateException.class, () -> TlsMaterial.of("/etc/cdc/does-not-exist.pem", null, null, true));
    }

    @Test
    @DisplayName("the certificate of the authority is trusted by the client")
    void theCertificateOfTheAuthorityIsTrustedByTheClient() throws Exception {
        Assumptions.assumeTrue(generated, "the certificate could not be generated, skipping");

        TlsMaterial material = TlsMaterial.of(certificate.toString(), null, null, true);
        assertNotNull(material.socketFactory());

        SSLContext serverContext = serverContext();
        try (SSLServerSocket server = (SSLServerSocket)
                serverContext.getServerSocketFactory().createServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            ExecutorService pool = Executors.newSingleThreadExecutor();
            try {
                Future<String> accepted = pool.submit(() -> {
                    try (SSLSocket socket = (SSLSocket) server.accept()) {
                        socket.startHandshake();
                        return "handshake";
                    }
                });

                try (SSLSocket socket = (SSLSocket) material.socketFactory()
                        .createSocket(InetAddress.getLoopbackAddress(), server.getLocalPort())) {
                    socket.setSSLParameters(material.parameters());
                    socket.startHandshake();
                    assertNotNull(socket.getSession().getPeerCertificates());
                }
                assertEquals("handshake", accepted.get(30, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
        }
    }

    /**
     * The context of the test server: it holds the key of the generated certificate.
     *
     * @return the context
     * @throws Exception when the keystore cannot be read
     */
    private static SSLContext serverContext() throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (var in = Files.newInputStream(keystore)) {
            store.load(in, PASSWORD.toCharArray());
        }
        KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(store, PASSWORD.toCharArray());
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(factory.getKeyManagers(), null, null);
        return context;
    }
}
