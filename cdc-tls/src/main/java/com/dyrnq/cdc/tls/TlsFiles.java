package com.dyrnq.cdc.tls;

import java.nio.file.Path;

/**
 * The keystore files of a TLS material.
 *
 * <p>Some clients only accept the key material as files: the client of ZooKeeper, for example,
 * reads a keystore and a truststore from the disk and knows nothing else.
 *
 * @param keyStore         the file of the keystore of the client, {@code null} when the connection
 *                         does not use a client certificate
 * @param keyStorePassword the password of the keystore
 * @param trustStore       the file of the truststore
 * @param trustStorePassword the password of the truststore
 */
public record TlsFiles(Path keyStore, String keyStorePassword, Path trustStore, String trustStorePassword) {

    /**
     * @return whether the files hold a client certificate
     */
    public boolean hasKeyStore() {
        return keyStore != null;
    }
}
