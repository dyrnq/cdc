package com.dyrnq.cdc.sink.es;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The client of Elasticsearch: the calls of the landing over the REST API of the cluster.
 *
 * <p>The client is the low level one of the REST API ({@code elasticsearch-rest-client}): it
 * does not know anything about the indices, it only sends the requests and hands the answers
 * back. Everything that has to do with the CDC (the names of the indices, the documents, the
 * bulk) lives in the other classes of the package.
 */
public final class EsClient implements EsCluster {

    private final RestClient client;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Opens the client.
     *
     * @param options the options of the landing
     * @throws IOException when the client cannot be created
     */
    public EsClient(EsSinkOptions options) throws IOException {
        HttpHost[] hosts = options.hosts().stream()
                .map(host -> HttpHost.create(options.host(host)))
                .toArray(HttpHost[]::new);
        RestClientBuilder builder = RestClient.builder(hosts);
        // the context of the TLS is built before the callback: the callback cannot throw
        SSLContext context = sslContext(options);
        builder.setRequestConfigCallback(
                config -> config.setConnectTimeout(options.connectTimeoutMs()).setSocketTimeout(options.timeoutMs()));
        builder.setHttpClientConfigCallback(http -> {
            if (options.hasCredentials()) {
                CredentialsProvider provider = new BasicCredentialsProvider();
                provider.setCredentials(
                        AuthScope.ANY, new UsernamePasswordCredentials(options.username(), options.password()));
                http.setDefaultCredentialsProvider(provider);
            }
            if (context != null) {
                http.setSSLContext(context);
                if (options.trustCert()) {
                    // the certificate of the server is not verified
                    http.setSSLHostnameVerifier(NoopHostnameVerifier.INSTANCE);
                }
            }
            return http;
        });
        this.client = builder.build();
    }

    /**
     * The context of the TLS of the connection.
     *
     * @param options the options of the landing
     * @return the context, {@code null} when the certificate of the server is the one of the
     *         authority of the runtime
     */
    private static SSLContext sslContext(EsSinkOptions options) throws IOException {
        try {
            if (options.trustCert()) {
                // every certificate is trusted: it is meant for a cluster of a test
                SSLContext context = SSLContext.getInstance("TLS");
                context.init(null, trustAll(), new java.security.SecureRandom());
                return context;
            }
            if (!options.caCert().isEmpty()) {
                CertificateFactory factory = CertificateFactory.getInstance("X.509");
                Certificate certificate;
                try (InputStream in = new FileInputStream(options.caCert())) {
                    certificate = factory.generateCertificate(in);
                }
                KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
                store.load(null, null);
                store.setCertificateEntry("cdc", certificate);
                TrustManagerFactory managers =
                        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                managers.init(store);
                SSLContext context = SSLContext.getInstance("TLS");
                context.init(null, managers.getTrustManagers(), null);
                return context;
            }
            return null;
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("The context of the TLS cannot be created: " + e.getMessage(), e);
        }
    }

    /**
     * Whether an index exists.
     *
     * @param index the name of the index
     * @return whether the index exists
     * @throws IOException when the cluster cannot be reached
     */
    @Override
    public boolean exists(String index) throws IOException {
        Request request = new Request("HEAD", "/" + index);
        try {
            Response response = client.performRequest(request);
            // The client does not raise an error for a HEAD request that the cluster answers with
            // a 404: the status of the answer is the only thing that tells the truth here.
            return response.getStatusLine().getStatusCode() != 404;
        } catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                return false;
            }
            throw e;
        }
    }

    /**
     * The mapping of an index.
     *
     * <p>The mapping of an index that exists is not modified, so it is the truth about what the
     * cluster does with the values: the landing checks them against it.
     *
     * @param index the name of the index
     * @return the mapping, as the cluster answers it
     * @throws IOException when the cluster cannot be reached
     */
    @Override
    public JsonNode mapping(String index) throws IOException {
        Request request = new Request("GET", "/" + index + "/_mapping");
        Response response = client.performRequest(request);
        String answer = body(response);
        if (answer.isEmpty()) {
            return MAPPER.createObjectNode();
        }
        return MAPPER.readTree(answer);
    }

    /**
     * Creates an index with its mapping.
     *
     * @param index the name of the index
     * @param body  the body of the request (the mapping)
     * @throws IOException when the index cannot be created
     */
    @Override
    public void create(String index, String body) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(body);
        client.performRequest(request);
    }

    /**
     * Adds the columns that the mapping of an index does not have.
     *
     * <p>The types of the columns that the index has are not changed: the mapping of an index is
     * the contract of the values, and the cluster refuses to change the type of a field.
     *
     * @param index the name of the index
     * @param body  the body of the request (the properties of the columns)
     * @throws IOException when the mapping cannot be updated
     */
    @Override
    public void updateMapping(String index, String body) throws IOException {
        Request request = new Request("PUT", "/" + index + "/_mapping");
        request.setJsonEntity(body);
        client.performRequest(request);
    }

    /**
     * Sends a bulk request.
     *
     * <p>The request itself can fail (the cluster is not reachable): the failure is then an
     * {@link IOException}, which is a transient one. The request can also succeed while some of
     * the documents are refused: the failures of the items are returned then, and the caller
     * tells the permanent ones from the transient ones.
     *
     * @param body the body of the request (the NDJSON of the actions)
     * @return the failures of the items, empty when every item was accepted
     * @throws IOException when the request cannot be sent
     */
    @Override
    public List<EsBulkFailure> bulk(String body) throws IOException {
        Request request = new Request("POST", "/_bulk");
        request.setJsonEntity(body);
        Response response = client.performRequest(request);
        return failures(body(response));
    }

    /**
     * The failures of the items of a bulk request.
     *
     * <p>The answer of a bulk holds one item per action, in the order of the actions: the number
     * of the item is the number of the action, so that the change that failed is known.
     *
     * @param answer the answer of the cluster, as a text
     * @return the failures of the items, empty when every item was accepted
     * @throws IOException when the answer cannot be read
     */
    static List<EsBulkFailure> failures(String answer) throws IOException {
        List<EsBulkFailure> failures = new ArrayList<>();
        if (answer == null || answer.isEmpty()) {
            return failures;
        }
        JsonNode root = MAPPER.readTree(answer);
        int item = 0;
        for (JsonNode node : root.path("items")) {
            JsonNode error = errorOf(node);
            if (error != null) {
                failures.add(new EsBulkFailure(
                        item,
                        error.path("type").asText("error"),
                        error.path("reason").asText("")));
            }
            item++;
        }
        return failures;
    }

    /**
     * The error of an item of a bulk, whatever the action of the item is.
     *
     * @param item the item of the answer
     * @return the error, {@code null} when the item was accepted
     */
    private static JsonNode errorOf(JsonNode item) {
        for (String action : List.of("index", "create", "update", "delete")) {
            JsonNode error = item.path(action).path("error");
            if (!error.isMissingNode()) {
                return error;
            }
        }
        return null;
    }

    /**
     * The body of a response.
     *
     * @param response the response
     * @return the body, as a text
     * @throws IOException when the body cannot be read
     */
    private static String body(Response response) throws IOException {
        if (response.getEntity() == null) {
            return "";
        }
        return new String(response.getEntity().getContent().readAllBytes(), StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        client.close();
    }

    /**
     * A trust manager that trusts every certificate.
     *
     * <p>It is only used when the option {@code trust-cert} is on.
     */
    static final class TrustAllManager implements X509TrustManager {

        @Override
        public void checkClientTrusted(java.security.cert.X509Certificate[] chain, String authType) {
            // every certificate is trusted
        }

        @Override
        public void checkServerTrusted(java.security.cert.X509Certificate[] chain, String authType) {
            // every certificate is trusted
        }

        @Override
        public java.security.cert.X509Certificate[] getAcceptedIssuers() {
            return new java.security.cert.X509Certificate[0];
        }
    }

    /**
     * The trust managers of a context that trusts every certificate.
     *
     * @return the trust managers
     */
    static TrustManager[] trustAll() {
        return new TrustManager[] {new TrustAllManager()};
    }
}
