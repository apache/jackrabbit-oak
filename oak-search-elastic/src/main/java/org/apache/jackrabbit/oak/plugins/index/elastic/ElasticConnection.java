/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.jackrabbit.oak.plugins.index.elastic;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.instrumentation.NoopInstrumentation;
import co.elastic.clients.transport.rest5_client.Rest5ClientTransport;
import co.elastic.clients.transport.rest5_client.low_level.Rest5Client;
import co.elastic.clients.transport.rest5_client.low_level.Rest5ClientBuilder;
import org.apache.hc.client5.http.config.TlsConfig;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.hc.core5.util.Timeout;
import org.apache.jackrabbit.oak.plugins.index.elastic.internal.ElasticFeatureToggles;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * This class represents an Elasticsearch Connection with the related <code>RestHighLevelClient</code>.
 * As per Elasticsearch documentation: the client is thread-safe, there should be one instance per application and it
 * must be closed when it is not needed anymore.
 *
 * <p>
 * The getClient() initializes the rest client on the first call.
 * Once close() is invoked this instance cannot be used anymore.
 */
public class ElasticConnection implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(ElasticConnection.class);

    protected static final String DEFAULT_SCHEME = "http";
    protected static final String DEFAULT_HOST = "127.0.0.1";
    protected static final int DEFAULT_PORT = 9200;
    protected static final String DEFAULT_API_KEY_ID = "";
    protected static final String DEFAULT_API_KEY_SECRET = "";
    protected static final int DEFAULT_MAX_RETRY_TIME = 0;
    protected static final int ES_SOCKET_TIMEOUT = 120000;

    // see ElasticFeatureToggles.FT_OAK_12366
    static final TlsConfig HTTP1_TLS_CONFIG = TlsConfig.custom()
            .setVersionPolicy(HttpVersionPolicy.FORCE_HTTP_1)
            .build();

    /**
     * Feature toggle for OAK-12234: process Elastic async responses on a dedicated executor instead of the JDK
     * {@link ForkJoinPool#commonPool() common pool}. Enabled by default (bug fix). When the toggle is flipped the
     * shared {@link #FT_OAK_12234_DISABLE} flag is set to {@code true} and response handling falls back to the common
     * pool, restoring the previous behaviour.
     * <p>
     * Note: this toggle predates the convention (see {@link ElasticFeatureToggles}) of keeping feature toggle flags
     * out of exported packages, and has already shipped in a release, so it cannot be moved without breaking the
     * OSGi API baseline. Do not add new toggles here -- use {@link ElasticFeatureToggles} instead.
     */
    public static final String FT_OAK_12234 = "FT_OAK-12234";
    public static final AtomicBoolean FT_OAK_12234_DISABLE = new AtomicBoolean(false);

    /**
     * System property to size the shared executor used to process Elastic async responses. These threads are mostly
     * blocked enqueueing results or evaluating ACLs (I/O bound) rather than CPU bound, so the default is intentionally
     * larger than the number of cores. It is read once when the shared pool is first created.
     */
    static final String PROP_RESPONSE_THREAD_POOL_SIZE = "oak.elastic.searchResponseThreadPoolSize";
    private static final int DEFAULT_RESPONSE_THREAD_POOL_SIZE =
            Math.min(32, Math.max(4, Runtime.getRuntime().availableProcessors() * 2));
    /**
     * Master switch for HTTP gzip on Elastic REST calls. Defaults to enabled.
     */
    static final String PROP_HTTP_COMPRESSION_ENABLED = "oak.elastic.httpCompressionEnabled";

    /**
     * Opts into gzip compression of HTTP request bodies when HTTP gzip is enabled.
     */
    static final String PROP_HTTP_REQUEST_COMPRESSION_ENABLED = "oak.elastic.httpRequestCompressionEnabled";

    private final String indexPrefix;
    private final String scheme;
    private final String host;
    private final int port;

    // API key credentials
    private final String apiKeyId;
    private final String apiKeySecret;

    private volatile Clients clients;

    private final AtomicBoolean isClosed = new AtomicBoolean(false);

    /**
     * Creates an {@code ElasticsearchConnection} instance with the given scheme, host address and port that support API
     * key-based authentication.
     *
     * @param indexPrefix  the prefix to be used for index creation
     * @param scheme       the name {@code HttpHost.scheme} name
     * @param host         the hostname (IP or DNS name)
     * @param port         the Elasticsearch port for incoming HTTP requests (transport client not supported)
     * @param apiKeyId     the unique id of the API key
     * @param apiKeySecret the generated API secret
     * @see <a href="https://www.elastic.co/guide/en/elasticsearch/reference/current/security-api.html#security-api-keys">Elasticsearch Security API Keys</a>
     */
    private ElasticConnection(@NotNull String indexPrefix, @NotNull String scheme, @NotNull String host,
                              @NotNull Integer port, String apiKeyId, String apiKeySecret) {
        this.indexPrefix = indexPrefix;
        this.scheme = scheme;
        this.host = host;
        this.port = port;
        this.apiKeyId = apiKeyId;
        this.apiKeySecret = apiKeySecret;
    }

    /**
     * Instantiates both RHL client (old) and the Java client by sharing the REST High Level Client transport layer
     * to follow the proposed migration strategy:
     * <a href="https://www.elastic.co/guide/en/elasticsearch/client/java-api-client/7.16/migrate-hlrc.html">Migrate HLRC</a>
     * It double-checks locking to get good performance and avoid double initialization
     */
    private Clients getClients() {
        if (isClosed.get()) {
            throw new IllegalStateException("Already closed");
        }

        // double-checked locking to get good performance and avoid double initialization
        if (clients == null) {
            synchronized (this) {
                if (clients == null) {
                    Rest5ClientBuilder builder = Rest5Client.builder(new HttpHost(scheme, host, port));
                    boolean compressionEnabled = Boolean.parseBoolean(
                            System.getProperty(PROP_HTTP_COMPRESSION_ENABLED, "true"));
                    boolean requestCompressionEnabled = compressionEnabled
                            && Boolean.getBoolean(PROP_HTTP_REQUEST_COMPRESSION_ENABLED);
                    List<Header> headers = new ArrayList<>(2);
                    if (apiKeyId != null && !apiKeyId.isEmpty() &&
                            apiKeySecret != null && !apiKeySecret.isEmpty()) {
                        String apiKeyAuth = Base64.getEncoder().encodeToString(
                                (apiKeyId + ":" + apiKeySecret).getBytes(StandardCharsets.UTF_8)
                        );
                        headers.add(new BasicHeader("Authorization", "ApiKey " + apiKeyAuth));
                    }
                    // REST5 enables gzip in both directions when request compression is enabled.
                    if (compressionEnabled && !requestCompressionEnabled) {
                        headers.add(new BasicHeader("Accept-Encoding", "gzip"));
                    }
                    if (!headers.isEmpty()) {
                        builder.setDefaultHeaders(headers.toArray(Header[]::new));
                    }
                    builder.setConnectionConfigCallback(
                            connectConf -> connectConf.setSocketTimeout(Timeout.ofMilliseconds(ES_SOCKET_TIMEOUT))
                    );
                    if (!ElasticFeatureToggles.FT_OAK_12366_DISABLE.get()) {
                        builder.setConnectionManagerCallback(connManager ->
                                connManager.setDefaultTlsConfig(HTTP1_TLS_CONFIG));
                    }
                    builder.setCompressionEnabled(requestCompressionEnabled);

                    Rest5Client httpClient = builder.build();

                    ElasticsearchTransport transport = new Rest5ClientTransport(
                            httpClient, new JacksonJsonpMapper(), null, NoopInstrumentation.INSTANCE);
                    ElasticsearchClient esClient = new ElasticsearchClient(transport);
                    ElasticsearchAsyncClient esAsyncClient = new ElasticsearchAsyncClient(transport);
                    clients = new Clients(esClient, esAsyncClient);
                }
            }
        }
        return clients;
    }

    /**
     * Gets the Elasticsearch Client
     * @return the Elasticsearch client
     */
    public ElasticsearchClient getClient() {
        return getClients().client;
    }

    /**
     * Gets the Elasticsearch Asynchronous Client
     * @return the Elasticsearch client
     */
    public ElasticsearchAsyncClient getAsyncClient() {
        return getClients().asyncClient;
    }

    /**
     * Returns the {@link Executor} to use when processing Elastic async responses (e.g. via
     * {@code CompletableFuture.whenCompleteAsync}). It returns a shared, JVM-wide thread pool so that response handling
     * never runs on the Elastic client I/O dispatcher thread nor competes with callers that drive the query from the
     * {@link ForkJoinPool#commonPool() common pool}. The pool is shared across all connections to bound the total number
     * of callback threads. When the {@link #FT_OAK_12234_DISABLE} toggle is set, the common pool is returned instead,
     * restoring the previous behaviour.
     */
    public Executor getResponseExecutor() {
        return FT_OAK_12234_DISABLE.get() ? ForkJoinPool.commonPool() : ResponseExecutorHolder.INSTANCE;
    }

    /**
     * Initialization-on-demand holder for the shared async response executor. The pool is created lazily on first use
     * (i.e. on the first async query) and lives for the JVM lifetime; its daemon threads time out when idle so an unused
     * pool costs nothing and does not prevent the JVM from exiting.
     */
    private static final class ResponseExecutorHolder {
        static final ExecutorService INSTANCE = createResponseExecutor();
    }

    static ExecutorService createResponseExecutor() {
        int size = Integer.getInteger(PROP_RESPONSE_THREAD_POOL_SIZE, DEFAULT_RESPONSE_THREAD_POOL_SIZE);
        LOG.info("Creating shared Elastic async response executor with {} threads", size);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(size, new ResponseThreadFactory());
        executor.setKeepAliveTime(60, TimeUnit.SECONDS);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    private static class ResponseThreadFactory implements ThreadFactory {
        private final AtomicInteger count = new AtomicInteger();

        @Override
        public Thread newThread(@NotNull Runnable r) {
            Thread t = new Thread(r, "elastic-search-response-" + count.incrementAndGet());
            t.setDaemon(true);
            return t;
        }
    }

    public String getIndexPrefix() {
        return indexPrefix;
    }

    /**
     * Checks if elastic server is available for connection.
     * @return true if available, false otherwise.
     */
    public boolean isAvailable() {
        try {
            // When removing this feature flag, we might want to keep an option to use the ping call instead of the
            // authenticate call in order to support Elasticsearch clusters with xpack.security disabled.
            if (ElasticFeatureToggles.FT_OAK_12381_DISABLE.get()) {
                // Legacy behaviour
                return this.getClient().ping().value();
            } else {
                // This validates connection and API key validity but does not require any special permissions
                this.getClient().security().authenticate();
                return true;
            }
        } catch (Exception e) {
            LOG.warn("Error checking connection for {}, message: {}", this, e.getMessage());
            LOG.debug("", e);
            return false;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (clients != null) {
            if (clients.client != null) {
                // standard and async clients are based on the same transport layer. We can just close the one from the
                // standard client
                clients.client._transport().close();
            }
        }
        isClosed.set(true);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ElasticConnection that = (ElasticConnection) o;
        return port == that.port &&
                Objects.equals(scheme, that.scheme) &&
                Objects.equals(host, that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexPrefix, scheme, host, port);
    }

    @Override
    public String toString() {
        return scheme + "://" + host + ":" + port + "/" + indexPrefix;
    }

    private static class Clients {
        public final ElasticsearchClient client;
        public final ElasticsearchAsyncClient asyncClient;

        Clients(ElasticsearchClient client, ElasticsearchAsyncClient asyncClient) {
            this.client = client;
            this.asyncClient = asyncClient;
        }
    }

    /**
     * Returns a new {@code Builder.IndexPrefixStep} instance to allow a step by step construction of a
     * {@link ElasticConnection} object.
     */
    public static Builder.IndexPrefixStep newBuilder() {
        return new Builder.Steps();
    }

    // Step Builder pattern
    // https://github.com/iluwatar/java-design-patterns/tree/master/step-builder
    public static final class Builder {

        private Builder() {
        }

        /**
         * First Builder Step in charge of the mandatory indexPrefix. Next Step: {@link BasicConnectionStep}.
         */
        public interface IndexPrefixStep {
            BasicConnectionStep withIndexPrefix(String indexPrefix);
        }

        /**
         * Step in charge of handling connection parameters (with default option). Next step: {@link BuildStep}.
         */
        public interface BasicConnectionStep {
            BuildStep withConnectionParameters(
                    @NotNull String scheme,
                    @NotNull String host,
                    @NotNull Integer port
            );

            BuildStep withDefaultConnectionParameters();
        }

        /**
         * Step in charge of optional steps. Next step: {@link BuildStep}.
         */
        public interface OptionalSteps {
            BuildStep withApiKeys(String id, String secret);
        }

        /**
         * This is the final step in charge of building the {@link ElasticConnection}.
         * Validation should be here.
         * <p>
         * It adds support for {@link OptionalSteps}.
         */
        public interface BuildStep extends OptionalSteps {
            ElasticConnection build();
        }

        private static class Steps implements IndexPrefixStep, BasicConnectionStep, OptionalSteps, BuildStep {

            private String indexPrefix;

            private String scheme;
            private String host;
            private Integer port;

            private String apiKeyId;
            private String apiKeySecret;

            @Override
            public BasicConnectionStep withIndexPrefix(@NotNull String indexPrefix) {
                this.indexPrefix = indexPrefix;
                return this;
            }

            @Override
            public BuildStep withConnectionParameters(@NotNull String scheme, @NotNull String host, @NotNull Integer port) {
                this.scheme = scheme;
                this.host = host;
                this.port = port;
                return this;
            }

            @Override
            public BuildStep withDefaultConnectionParameters() {
                return withConnectionParameters(ElasticConnection.DEFAULT_SCHEME, ElasticConnection.DEFAULT_HOST, ElasticConnection.DEFAULT_PORT);
            }

            @Override
            public BuildStep withApiKeys(String id, String secret) {
                this.apiKeyId = id;
                this.apiKeySecret = secret;
                return this;
            }

            @Override
            public ElasticConnection build() {
                if (!ElasticIndexNameHelper.isValidPrefix(indexPrefix)) {
                    throw new IllegalArgumentException("The indexPrefix does not follow the elasticsearch naming convention: " + indexPrefix);
                }
                return new ElasticConnection(
                        Objects.requireNonNull(indexPrefix, "indexPrefix must be not null"),
                        Objects.requireNonNull(scheme, "scheme must be not null"),
                        Objects.requireNonNull(host, "host must be not null"),
                        Objects.requireNonNull(port, "port must be not null"),
                        apiKeyId, apiKeySecret);
            }
        }
    }
}
