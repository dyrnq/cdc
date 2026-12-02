package com.dyrnq.cdc.tls;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * The TLS material of a client connection: the socket factory and the parameters that the client
 * of the broker needs.
 *
 * <p>It is built out of the files of the deployment:
 * <ul>
 *     <li>the certificate of the authority that signed the certificate of the server (a PEM file
 *         with one or more certificates);</li>
 *     <li>the certificate of the client and its private key (a PEM file each, the key in the
 *         PKCS#8 form) - they are only needed for a mutual TLS.</li>
 * </ul>
 *
 * <p>Without a certificate of the authority the truststore of the JVM is used (the one of
 * {@code javax.net.ssl.trustStore} or the {@code cacerts} of the JDK), so a deployment that
 * already configures the JVM does not have to name the files again.
 *
 * <p>The name of the host is verified against the certificate of the server (the endpoint
 * identification of the TLS), unless the deployment asks for it explicitly.
 *
 * <p>Some clients only accept the key material as files (the client of ZooKeeper, for example,
 * reads a keystore and a truststore from the disk and knows nothing else). {@link #writeTo(Path)}
 * writes the material as two PKCS#12 files for them.
 */
public final class TlsMaterial {

    /**
     * The algorithms of the private key that are tried, in that order.
     */
    private static final String[] KEY_ALGORITHMS = {"RSA", "EC", "DSA"};

    private final SSLSocketFactory socketFactory;

    private final SSLParameters parameters;

    /**
     * The keystore of the certificate of the client, {@code null} when the connection does not use
     * one.
     */
    private final KeyStore keyStore;

    /**
     * The password of the keystore of the client.
     */
    private final char[] keyStorePassword;

    /**
     * The truststore of the certificate of the authority, {@code null} when the truststore of the
     * JVM is used.
     */
    private final KeyStore trustStore;

    private TlsMaterial(
            SSLSocketFactory socketFactory,
            SSLParameters parameters,
            KeyStore keyStore,
            char[] keyStorePassword,
            KeyStore trustStore) {
        this.socketFactory = socketFactory;
        this.parameters = parameters;
        this.keyStore = keyStore;
        this.keyStorePassword = keyStorePassword;
        this.trustStore = trustStore;
    }

    /**
     * Builds the material of a connection.
     *
     * @param caFile         the PEM file of the certificate of the authority, {@code null} for the
     *                       truststore of the JVM
     * @param certFile       the PEM file of the certificate of the client, {@code null} when the
     *                       connection does not use a client certificate
     * @param keyFile        the PEM file of the private key of the client (PKCS#8)
     * @param verifyHostname whether the name of the host has to match the certificate of the
     *                       server
     * @return the material
     * @throws IllegalArgumentException when a file is missing or cannot be read
     * @throws IllegalStateException    when the material cannot be assembled
     */
    public static TlsMaterial of(String caFile, String certFile, String keyFile, boolean verifyHostname) {
        try {
            KeyManager[] keyManagers = null;
            KeyStore keyStore = null;
            char[] password = null;
            if (certFile != null && !certFile.isBlank()) {
                if (keyFile == null || keyFile.isBlank()) {
                    throw new IllegalArgumentException("The certificate of the client is configured (" + certFile
                            + "), but its private key is not: name it with tls-key-file");
                }
                password = randomPassword();
                keyStore = keyStore(certFile, keyFile, password);
                keyManagers = keyManagers(keyStore, password);
            }
            KeyStore trustStore = trustStore(caFile);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagers, trustManagers(trustStore), null);
            SSLParameters parameters = new SSLParameters();
            // The endpoint identification is what checks the name of the host against the
            // certificate of the server
            parameters.setEndpointIdentificationAlgorithm(verifyHostname ? "HTTPS" : null);
            return new TlsMaterial(context.getSocketFactory(), parameters, keyStore, password, trustStore);
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalStateException("Failed to build the TLS material: " + e.getMessage(), e);
        }
    }

    /**
     * @return the factory that opens the TLS sockets
     */
    public SSLSocketFactory socketFactory() {
        return socketFactory;
    }

    /**
     * @return the parameters of the TLS sockets
     */
    public SSLParameters parameters() {
        return parameters;
    }

    /**
     * Writes the material as the keystore files.
     *
     * <p>The truststore of the JVM is written as well when no certificate of the authority was
     * named: its anchors are copied into a truststore of our own, so that the file holds exactly
     * the authorities that the JVM trusts.
     *
     * @param directory the directory of the files; it has to exist
     * @return the files
     * @throws IOException when a file cannot be written
     */
    public TlsFiles writeTo(Path directory) throws IOException {
        try {
            String password = randomPasswordString();
            Path keyStoreFile = null;
            if (keyStore != null) {
                keyStoreFile = directory.resolve("keystore.p12");
                store(keyStore, keyStoreFile, password);
            }
            Path trustStoreFile = directory.resolve("truststore.p12");
            store(trustStore != null ? trustStore : defaultTrustStore(), trustStoreFile, password);
            return new TlsFiles(keyStoreFile, password, trustStoreFile, password);
        } catch (GeneralSecurityException e) {
            throw new IOException("Failed to write the keystore files of the TLS: " + e.getMessage(), e);
        }
    }

    /**
     * The trust managers of the certificate of the authority.
     *
     * @param trustStore the truststore, {@code null} for the truststore of the JVM
     * @return the trust managers, {@code null} for the default ones of the JVM
     * @throws GeneralSecurityException when the managers cannot be built
     */
    private static TrustManager[] trustManagers(KeyStore trustStore) throws GeneralSecurityException {
        if (trustStore == null) {
            // no certificate of the authority: the truststore of the JVM is used
            return null;
        }
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(trustStore);
        return factory.getTrustManagers();
    }

    /**
     * The truststore of the certificate of the authority.
     *
     * @param caFile the PEM file of the certificate, {@code null} for the truststore of the JVM
     * @return the truststore, {@code null} when the truststore of the JVM is used
     * @throws GeneralSecurityException when the truststore cannot be built
     * @throws IOException              when the file cannot be read
     */
    private static KeyStore trustStore(String caFile) throws GeneralSecurityException, IOException {
        if (caFile == null || caFile.isBlank()) {
            return null;
        }
        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        int index = 0;
        for (X509Certificate certificate : certificates(caFile)) {
            trustStore.setCertificateEntry("ca-" + (index++), certificate);
        }
        if (index == 0) {
            throw new IllegalArgumentException("The CA file " + caFile + " does not hold a certificate");
        }
        return trustStore;
    }

    /**
     * The truststore of the JVM: the authorities that it trusts.
     *
     * @return the truststore
     * @throws GeneralSecurityException when the truststore cannot be built
     * @throws IOException              when the truststore cannot be created
     */
    private static KeyStore defaultTrustStore() throws GeneralSecurityException, IOException {
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init((KeyStore) null);
        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        int index = 0;
        for (TrustManager manager : factory.getTrustManagers()) {
            if (manager instanceof X509TrustManager x509) {
                for (X509Certificate certificate : x509.getAcceptedIssuers()) {
                    trustStore.setCertificateEntry("ca-" + (index++), certificate);
                }
            }
        }
        if (index == 0) {
            throw new GeneralSecurityException("The truststore of the JVM does not hold any authority");
        }
        return trustStore;
    }

    /**
     * The keystore of the certificate of the client.
     *
     * @param certFile the PEM file of the certificate
     * @param keyFile  the PEM file of the private key (PKCS#8)
     * @param password the password of the keystore
     * @return the keystore
     * @throws GeneralSecurityException when the keystore cannot be built
     * @throws IOException              when the file cannot be read
     */
    private static KeyStore keyStore(String certFile, String keyFile, char[] password)
            throws GeneralSecurityException, IOException {
        List<X509Certificate> chain = certificates(certFile);
        if (chain.isEmpty()) {
            throw new IllegalArgumentException("The certificate file " + certFile + " does not hold a certificate");
        }
        PrivateKey key = privateKey(keyFile);
        // The keystore never leaves the heap, the password is only there because a PKCS#12
        // keystore wants one
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        keyStore.setKeyEntry("client", key, password, chain.toArray(new Certificate[0]));
        return keyStore;
    }

    /**
     * The key managers of the certificate of the client.
     *
     * @param keyStore the keystore of the client
     * @param password the password of the keystore
     * @return the key managers
     * @throws GeneralSecurityException when the managers cannot be built
     */
    private static KeyManager[] keyManagers(KeyStore keyStore, char[] password) throws GeneralSecurityException {
        KeyManagerFactory factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        factory.init(keyStore, password);
        return factory.getKeyManagers();
    }

    /**
     * Writes a keystore as a PKCS#12 file.
     *
     * @param store    the keystore
     * @param file     the file
     * @param password the password of the file
     * @throws IOException              when the file cannot be written
     * @throws GeneralSecurityException when the keystore cannot be stored
     */
    private static void store(KeyStore store, Path file, String password) throws IOException, GeneralSecurityException {
        try (OutputStream out = Files.newOutputStream(file)) {
            store.store(out, password.toCharArray());
        }
    }

    /**
     * Reads the certificates of a PEM file.
     *
     * @param file the file
     * @return the certificates
     * @throws GeneralSecurityException when the certificates cannot be read
     * @throws IOException              when the file cannot be read
     */
    private static List<X509Certificate> certificates(String file) throws GeneralSecurityException, IOException {
        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        List<X509Certificate> out = new ArrayList<>();
        try (InputStream in = Files.newInputStream(Path.of(file))) {
            for (Certificate certificate : factory.generateCertificates(in)) {
                out.add((X509Certificate) certificate);
            }
        }
        return out;
    }

    /**
     * Reads the private key of a PEM file (the PKCS#8 form, the one of {@code openssl pkcs8 -topk8}).
     *
     * @param file the file
     * @return the key
     * @throws GeneralSecurityException when the key cannot be read
     * @throws IOException              when the file cannot be read
     */
    private static PrivateKey privateKey(String file) throws GeneralSecurityException, IOException {
        String pem = Files.readString(Path.of(file), StandardCharsets.UTF_8);
        String base64 = pem.replaceAll("-----BEGIN [A-Z ]+-----", "")
                .replaceAll("-----END [A-Z ]+-----", "")
                .replaceAll("\\s", "");
        byte[] der;
        try {
            der = Base64.getDecoder().decode(base64);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("The private key " + file + " is not a PEM file: " + e.getMessage(), e);
        }
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
        for (String algorithm : KEY_ALGORITHMS) {
            try {
                return KeyFactory.getInstance(algorithm).generatePrivate(spec);
            } catch (InvalidKeySpecException e) {
                // the key is of another algorithm, the next one is tried
            }
        }
        throw new IllegalArgumentException("The private key " + file + " is not a PKCS#8 key of RSA, EC or DSA");
    }

    /**
     * @return a password for the in-memory keystore
     */
    private static char[] randomPassword() {
        byte[] bytes = new byte[16];
        new SecureRandom().nextBytes(bytes);
        char[] password = new char[bytes.length];
        for (int i = 0; i < bytes.length; i++) {
            password[i] = (char) ('a' + (bytes[i] % 26));
        }
        return password;
    }

    /**
     * @return a password for a keystore file
     */
    private static String randomPasswordString() {
        return new String(randomPassword());
    }
}
