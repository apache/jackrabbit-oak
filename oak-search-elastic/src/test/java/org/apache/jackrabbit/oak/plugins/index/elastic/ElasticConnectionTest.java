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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.contrib.java.lang.system.RestoreSystemProperties;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.hc.core5.http2.HttpVersionPolicy;
import org.apache.jackrabbit.oak.plugins.index.elastic.internal.ElasticFeatureToggles;

public class ElasticConnectionTest {

    @Rule
    public final RestoreSystemProperties restoreSystemProperties = new RestoreSystemProperties();

    @Test
    public void ft_oak_12234_toggleShouldBeRemoved() {
        // Time-bombed: if this test fails, the feature toggle FT_OAK_12234 and its guard in
        // ElasticConnection#getResponseExecutor should be cleaned up — the fix has been in production long enough.
        assertTrue("Feature toggle " + ElasticConnection.FT_OAK_12234 + " is overdue for removal",
                LocalDate.now().isBefore(LocalDate.of(2027, 6, 2)));
    }

    @Test
    public void ft_oak_12366_toggleShouldBeRemoved() {
        // Time-bombed: if this test fails, the feature toggle FT_OAK_12366 and its guard in
        // ElasticConnection#getClients should be cleaned up — the fix has been in production long enough.
        assertTrue("Feature toggle " + ElasticFeatureToggles.FT_OAK_12366 + " is overdue for removal",
                LocalDate.now().isBefore(LocalDate.of(2027, 9, 15)));
    }

    @Test
    public void ft_oak_12381_toggleShouldBeRemoved() {
        // Time-bombed: if this test fails, the feature toggle FT_OAK_12381 and its guards in
        // ElasticConnection#isAvailable, ElasticIndexCleaner, ElasticIndexStatistics and ElasticIndexInfoProvider
        // should be cleaned up.
        assertTrue("Feature toggle " + ElasticFeatureToggles.FT_OAK_12381 + " is overdue for removal",
                LocalDate.now().isBefore(LocalDate.of(2027, 10, 1)));
    }

    @After
    public void resetToggle() {
        ElasticConnection.FT_OAK_12234_DISABLE.set(false);
        ElasticFeatureToggles.FT_OAK_12366_DISABLE.set(false);
        System.clearProperty(ElasticConnection.PROP_RESPONSE_THREAD_POOL_SIZE);
    }

    private static ElasticConnection defaultConnection() {
        return ElasticConnection.newBuilder()
                .withIndexPrefix("my+test")
                .withDefaultConnectionParameters()
                .build();
    }

    @Test
    public void uniqueClient() throws IOException {
        ElasticConnection connection = ElasticConnection.newBuilder()
                .withIndexPrefix("my+test")
                .withDefaultConnectionParameters()
                .build();
        
        ElasticsearchClient client1 = connection.getClient();
        ElasticsearchClient client2 = connection.getClient();
        
        assertEquals(client1, client2);

        connection.close();
    }

    @Test(expected = IllegalStateException.class)
    public void alreadyClosedConnection() throws IOException {
        ElasticConnection connection = ElasticConnection.newBuilder()
                .withIndexPrefix("my.test")
                .withDefaultConnectionParameters()
                .build();

        connection.close();

        connection.getClient();
    }

    @Test(expected = IllegalArgumentException.class)
    public void emptyIndexPrefix() {
        ElasticConnection.newBuilder()
                .withIndexPrefix("")
                .withDefaultConnectionParameters()
                .build();
    }

    @Test(expected = IllegalArgumentException.class)
    public void indexPrefixStartingWithNotAllowedChars() {
        ElasticConnection.newBuilder()
                .withIndexPrefix(".cannot_start_with_dot")
                .withDefaultConnectionParameters()
                .build();
    }

    @Test(expected = IllegalArgumentException.class)
    public void indexPrefixWithNotAllowedChars() {
        ElasticConnection.newBuilder()
                .withIndexPrefix("cannot_have_*_chars")
                .withDefaultConnectionParameters()
                .build();
    }

    @Test
    public void responseExecutorIsSharedAndDecoupledFromCommonPool() throws IOException {
        try (ElasticConnection c1 = defaultConnection(); ElasticConnection c2 = defaultConnection()) {
            Executor executor = c1.getResponseExecutor();
            // the dedicated executor decouples async response processing from the common pool (OAK-12234)
            assertNotSame(ForkJoinPool.commonPool(), executor);
            // the pool is shared JVM-wide, so every connection hands out the same instance
            assertSame(executor, c2.getResponseExecutor());
        }
    }

    @Test
    public void responseExecutorFallsBackToCommonPoolWhenToggleDisabled() throws IOException {
        ElasticConnection.FT_OAK_12234_DISABLE.set(true);
        try (ElasticConnection connection = defaultConnection()) {
            assertSame(ForkJoinPool.commonPool(), connection.getResponseExecutor());
        }
    }

    @Test
    public void http1TlsConfigForcesHttp1() {
        // OAK-12366: bulk ingestion (up to 8MB payloads) has been observed to trigger H2 stream resets when
        // multiplexed over a single HTTP/2 connection, so the client is forced down to HTTP/1.1 by default.
        assertEquals(HttpVersionPolicy.FORCE_HTTP_1, ElasticConnection.HTTP1_TLS_CONFIG.getHttpVersionPolicy());
    }

    @Test
    public void connectionBuildsWithHttp1ToggleEnabled() throws IOException {
        try (ElasticConnection connection = defaultConnection()) {
            assertNotNull(connection.getClient());
        }
    }

    @Test
    public void connectionBuildsWithHttp1ToggleDisabled() throws IOException {
        ElasticFeatureToggles.FT_OAK_12366_DISABLE.set(true);
        try (ElasticConnection connection = defaultConnection()) {
            assertNotNull(connection.getClient());
        }
    }

    @Test
    public void responseExecutorHonoursPoolSizeSystemProperty() {
        // the shared pool is created once per JVM, so verify the sizing via the factory directly
        System.setProperty(ElasticConnection.PROP_RESPONSE_THREAD_POOL_SIZE, "3");
        ExecutorService executor = ElasticConnection.createResponseExecutor();
        try {
            assertEquals(3, ((ThreadPoolExecutor) executor).getMaximumPoolSize());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void bulkRequestsAreUncompressedAndAcceptGzipResponsesByDefault() throws Exception {
        System.clearProperty(ElasticConnection.PROP_HTTP_COMPRESSION_ENABLED);
        System.clearProperty(ElasticConnection.PROP_HTTP_REQUEST_COMPRESSION_ENABLED);

        assertBulkCompression(null, List.of("gzip"));
    }

    @Test
    public void bulkRequestGzipCanBeEnabled() throws Exception {
        System.clearProperty(ElasticConnection.PROP_HTTP_COMPRESSION_ENABLED);
        System.setProperty(ElasticConnection.PROP_HTTP_REQUEST_COMPRESSION_ENABLED, "true");

        assertBulkCompression("gzip", List.of("gzip"));
    }

    @Test
    public void disablingHttpCompressionAlsoDisablesRequestGzip() throws Exception {
        System.setProperty(ElasticConnection.PROP_HTTP_COMPRESSION_ENABLED, "false");
        System.setProperty(ElasticConnection.PROP_HTTP_REQUEST_COMPRESSION_ENABLED, "true");

        assertBulkCompression(null, null);
    }

    private static void assertBulkCompression(String contentEncoding, List<String> acceptEncoding) throws Exception {
        CompletableFuture<BulkWireRequest> captured = new CompletableFuture<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/_bulk", exchange -> handleBulk(exchange, captured));
        server.start();
        try (ElasticConnection connection = ElasticConnection.newBuilder()
                .withIndexPrefix("probe")
                .withConnectionParameters("http", "127.0.0.1", server.getAddress().getPort())
                .withApiKeys("id", "secret")
                .build()) {
            BulkResponse response = connection.getAsyncClient().bulk(b -> b.operations(op -> op.index(i -> i
                    .index("probe").document(Map.of("message", "hello"))))).get(10, TimeUnit.SECONDS);
            BulkWireRequest request = captured.get(10, TimeUnit.SECONDS);
            assertEquals(contentEncoding, request.contentEncoding());
            assertEquals(acceptEncoding, request.acceptEncoding());
            assertEquals("ApiKey aWQ6c2VjcmV0", request.authorization());
            assertTrue(request.body().contains("\"message\":\"hello\""));
            assertEquals(1L, response.took());
            assertFalse(response.errors());
        } finally {
            server.stop(0);
        }
    }

    private static void handleBulk(HttpExchange exchange, CompletableFuture<BulkWireRequest> captured)
            throws IOException {
        try (exchange) {
            String contentEncoding = exchange.getRequestHeaders().getFirst("Content-Encoding");
            List<String> acceptEncoding = exchange.getRequestHeaders().get("Accept-Encoding");
            try (InputStream body = "gzip".equals(contentEncoding)
                    ? new GZIPInputStream(exchange.getRequestBody()) : exchange.getRequestBody()) {
                captured.complete(new BulkWireRequest(contentEncoding, acceptEncoding,
                        exchange.getRequestHeaders().getFirst("Authorization"),
                        new String(body.readAllBytes(), StandardCharsets.UTF_8)));
            }

            byte[] response = "{\"took\":1,\"errors\":false,\"items\":[]}".getBytes(StandardCharsets.UTF_8);
            if (acceptEncoding != null && acceptEncoding.contains("gzip")) {
                ByteArrayOutputStream buffer = new ByteArrayOutputStream();
                try (GZIPOutputStream gzip = new GZIPOutputStream(buffer)) {
                    gzip.write(response);
                }
                response = buffer.toByteArray();
                exchange.getResponseHeaders().set("Content-Encoding", "gzip");
            }
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("X-Elastic-Product", "Elasticsearch");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private record BulkWireRequest(String contentEncoding, List<String> acceptEncoding, String authorization,
                                   String body) {
    }
}
