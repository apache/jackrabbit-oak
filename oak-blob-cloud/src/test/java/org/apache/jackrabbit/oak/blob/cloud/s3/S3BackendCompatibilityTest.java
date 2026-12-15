/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.jackrabbit.oak.blob.cloud.s3;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

import org.apache.jackrabbit.oak.commons.collections.ListUtils;
import org.apache.jackrabbit.oak.commons.collections.SetUtils;
import org.apache.jackrabbit.oak.plugins.blob.datastore.directaccess.DataRecordDownloadOptions;
import org.apache.jackrabbit.oak.spi.blob.data.DataIdentifier;
import org.apache.jackrabbit.oak.spi.blob.data.DataRecord;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Compatibility tests for listing and direct-access configuration in {@link S3Backend}.
 */
public class S3BackendCompatibilityTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void getAllIdentifiersDuringUploadHandoff() throws Exception {
        List<S3Object> uploaded = new ArrayList<>();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class)))
                .thenAnswer(request -> ListObjectsV2Response.builder().contents(List.copyOf(uploaded)).build());
        S3Backend listingBackend = Mockito.spy(createListingBackend(client));
        Mockito.doNothing().when(listingBackend).init();
        Mockito.doNothing().when(listingBackend).close();
        Mockito.doAnswer(call -> {
            String id = call.getArgument(0).toString();
            uploaded.add(S3Object.builder().key(id.substring(0, 4) + "-" + id.substring(4)).build());
            return null;
        }).when(listingBackend).write(Mockito.any(), Mockito.any());

        List<Runnable> pendingUploads = new ArrayList<>();
        ExecutorService uploadExecutor = Mockito.mock(ExecutorService.class);
        Mockito.doAnswer(call -> pendingUploads.add(call.getArgument(0))).when(uploadExecutor).execute(Mockito.any());
        S3DataStore dataStore = new S3DataStore() {
            {
                executorService = uploadExecutor;
            }

            @Override
            protected S3Backend createBackend() {
                return listingBackend;
            }
        };
        dataStore.setStatisticsProvider(StatisticsProvider.NOOP);
        dataStore.init(folder.newFolder().getAbsolutePath());
        try {
            DataIdentifier first = dataStore.addRecord(new ByteArrayInputStream(new byte[] {1})).getIdentifier();
            DataIdentifier second = dataStore.addRecord(new ByteArrayInputStream(new byte[] {2})).getIdentifier();
            assertEquals(2, pendingUploads.size());

            Iterator<DataIdentifier> identifiers = dataStore.getAllIdentifiers();
            assertTrue(identifiers.hasNext());
            Mockito.verify(client, Mockito.never()).listObjectsV2(Mockito.any(ListObjectsV2Request.class));

            // Complete both uploads while the combined iterator is still on staging.
            pendingUploads.forEach(Runnable::run);
            assertEquals(Set.of(first, second), SetUtils.toSet(identifiers));
            Mockito.verify(client).listObjectsV2(Mockito.any(ListObjectsV2Request.class));
        } finally {
            dataStore.close();
        }
    }

    @Test
    public void listAcrossPagesAndFilterMetadata() throws Exception {
        Instant modified = Instant.ofEpochSecond(123);
        S3Object first = S3Object.builder().key("1234-abc").size(11L).lastModified(modified).build();
        S3Object second = S3Object.builder().key("1234-def").size(22L).lastModified(modified).build();
        S3Object metadata = S3Object.builder().key("META/repository-test").size(9L).lastModified(modified).build();
        Map<String, ListObjectsV2Response> pages = Map.of(
                "", ListObjectsV2Response.builder().contents(first, metadata)
                        .isTruncated(true).nextContinuationToken("empty").build(),
                "empty", ListObjectsV2Response.builder().isTruncated(true).nextContinuationToken("last").build(),
                "last", ListObjectsV2Response.builder().contents(second).isTruncated(false).build());
        List<String> tokens = new ArrayList<>();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class))).thenAnswer(call -> {
            ListObjectsV2Request request = call.getArgument(0);
            assertEquals("listing-test", request.bucket());
            assertEquals(Integer.valueOf(2), request.maxKeys());
            String token = Objects.toString(request.continuationToken(), "");
            tokens.add(token);
            ListObjectsV2Response page = pages.get(token);
            assertNotNull("Unexpected continuation token " + token, page);
            return page;
        });
        S3Backend backend = createListingBackend(client);

        List<DataIdentifier> expected = List.of(new DataIdentifier("1234abc"), new DataIdentifier("1234def"));
        Iterator<DataIdentifier> identifiers = backend.getAllIdentifiers();
        assertTrue(tokens.isEmpty());
        assertEquals(expected.get(0), identifiers.next());
        assertEquals(List.of(""), tokens);
        assertEquals(List.of(expected.get(1)), ListUtils.toList(identifiers));
        assertEquals(List.of("", "empty", "last"), tokens);

        tokens.clear();
        Iterator<DataRecord> records = backend.getAllRecords();
        assertTrue(tokens.isEmpty());
        DataRecord firstRecord = records.next();
        assertEquals(List.of(""), tokens);
        assertEquals(expected.get(0), firstRecord.getIdentifier());
        assertEquals(11, firstRecord.getLength());
        DataRecord secondRecord = records.next();
        assertEquals(expected.get(1), secondRecord.getIdentifier());
        assertEquals(22, secondRecord.getLength());
        assertEquals(modified.toEpochMilli(), secondRecord.getLastModified());
        assertFalse(records.hasNext());
        assertEquals(List.of("", "empty", "last"), tokens);
    }

    @Test
    public void firstPageFailureSurfacesDuringIteration() throws Exception {
        S3Exception failure = (S3Exception) S3Exception.builder().statusCode(503).build();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class))).thenThrow(failure);
        S3Backend backend = createListingBackend(client);

        Iterator<DataIdentifier> identifiers = backend.getAllIdentifiers();
        Iterator<DataRecord> records = backend.getAllRecords();
        assertSame(failure, assertThrows(S3Exception.class, identifiers::hasNext));
        assertSame(failure, assertThrows(S3Exception.class, records::hasNext));
    }

    @Test
    public void laterPageFailureSurfacesAfterFirstPage() throws Exception {
        S3Exception failure = (S3Exception) S3Exception.builder().statusCode(503).build();
        S3Object first = S3Object.builder().key("1234-abc").build();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class)))
                .thenReturn(ListObjectsV2Response.builder().contents(first).isTruncated(true)
                        .nextContinuationToken("next").build())
                .thenThrow(failure);
        S3Backend backend = createListingBackend(client);

        Iterator<DataIdentifier> identifiers = backend.getAllIdentifiers();
        assertEquals(new DataIdentifier("1234abc"), identifiers.next());
        assertSame(failure, assertThrows(S3Exception.class, identifiers::hasNext));
    }

    @Test
    public void setHttpDownloadURIExpirySecondsUpdatesField() throws Exception {
        // Setter coverage: direct-download expiry must be stored verbatim because
        // later cache/window calculations depend on this value.
        S3Backend backend = new S3Backend();

        backend.setHttpDownloadURIExpirySeconds(3600);

        assertEquals(3600, getIntField(backend, "httpDownloadURIExpirySeconds"));
    }

    @Test
    public void setHttpUploadURIExpirySecondsUpdatesField() throws Exception {
        // Setter coverage for the upload-side expiry used by presigned upload URIs.
        S3Backend backend = new S3Backend();

        backend.setHttpUploadURIExpirySeconds(1800);

        assertEquals(1800, getIntField(backend, "httpUploadURIExpirySeconds"));
    }

    @Test
    public void setHttpDownloadURICacheSizeCreatesAndDisablesCache() throws Exception {
        // Toggle the cache on and back off again to verify the configuration method
        // controls the backing cache lifecycle directly.
        S3Backend backend = new S3Backend();
        backend.setHttpDownloadURIExpirySeconds(3600);

        backend.setHttpDownloadURICacheSize(100);
        assertNotNull(getField(backend, "httpDownloadURICache"));

        backend.setHttpDownloadURICacheSize(0);
        assertNull(getField(backend, "httpDownloadURICache"));
    }

    @Test
    public void createHttpDownloadURIReturnsNullWhenDisabled() {
        // With download expiry left at the default disabled state, direct download
        // access must stay off and return null immediately.
        S3Backend backend = new S3Backend();

        URI downloadURI = backend.createHttpDownloadURI(
                new DataIdentifier("test"),
                DataRecordDownloadOptions.DEFAULT);

        assertNull(downloadURI);
    }

    @Test
    public void initiateHttpUploadReturnsNullWhenDisabled() {
        // Upload URIs use the same disabled-by-default contract when no expiry is configured.
        S3Backend backend = new S3Backend();

        assertNull(backend.initiateHttpUpload(1024, 1));
    }

    @Test
    public void createHttpDownloadURIReturnsPreExistingCachedURI() throws Exception {
        // Seed a cache entry directly, then verify the externally observable
        // behavior that the same URI is returned for the same download request.
        S3Backend backend = new S3Backend();
        DataIdentifier identifier = new DataIdentifier("cached");
        URI cachedUri = URI.create("https://cached.example/download");

        backend.setHttpDownloadURIExpirySeconds(300);
        backend.setHttpDownloadURICacheSize(10);
        setField(backend, "presignedDownloadURIVerifyExists", false);
        putIntoCache(getField(backend, "httpDownloadURICache"), identifier, cachedUri);

        assertEquals(cachedUri, backend.createHttpDownloadURI(identifier, DataRecordDownloadOptions.DEFAULT));
    }

    private static S3Backend createListingBackend(S3Client client) throws Exception {
        Mockito.when(client.listObjectsV2Paginator(Mockito.<Consumer<ListObjectsV2Request.Builder>>any()))
                .thenAnswer(call -> {
                    Consumer<ListObjectsV2Request.Builder> configure = call.getArgument(0);
                    ListObjectsV2Request.Builder request = ListObjectsV2Request.builder();
                    configure.accept(request);
                    return new ListObjectsV2Iterable(client, request.build());
                });
        Properties properties = new Properties();
        properties.setProperty(S3Constants.MAX_KEYS, "2");
        S3Backend backend = new S3Backend();
        backend.setBucket("listing-test");
        backend.setProperties(properties);
        setField(backend, "s3Client", client);
        setField(backend, "s3ReqDecorator", new S3RequestDecorator(properties));
        return backend;
    }

    private static int getIntField(S3Backend backend, String fieldName) throws Exception {
        Field field = S3Backend.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (int) field.get(backend);
    }

    private static Object getField(S3Backend backend, String fieldName) throws Exception {
        Field field = S3Backend.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(backend);
    }

    private static void setField(S3Backend backend, String fieldName, Object value) throws Exception {
        Field field = S3Backend.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(backend, value);
    }

    private static void putIntoCache(Object cache, Object key, Object value) throws Exception {
        Method put = cache.getClass().getMethod("put", Object.class, Object.class);
        put.setAccessible(true);
        put.invoke(cache, key, value);
    }
}
