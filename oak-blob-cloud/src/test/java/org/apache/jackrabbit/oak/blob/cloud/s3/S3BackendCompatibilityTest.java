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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import org.apache.jackrabbit.oak.commons.collections.IteratorUtils;
import org.apache.jackrabbit.oak.commons.collections.SetUtils;
import org.apache.jackrabbit.oak.plugins.blob.datastore.directaccess.DataRecordDownloadOptions;
import org.apache.jackrabbit.oak.spi.blob.data.DataIdentifier;
import org.junit.Test;
import org.mockito.Mockito;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Iterable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/**
 * Compatibility tests for listing and direct-access configuration in {@link S3Backend}.
 */
public class S3BackendCompatibilityTest {

    @Test
    public void getAllIdentifiersDuringUploadHandoff() throws Exception {
        List<S3Object> uploaded = new ArrayList<>();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2Paginator(Mockito.<Consumer<ListObjectsV2Request.Builder>>any()))
                .thenReturn(new ListObjectsV2Iterable(client, ListObjectsV2Request.builder().build()));
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class)))
                .thenAnswer(request -> ListObjectsV2Response.builder().contents(List.copyOf(uploaded)).build());
        S3Backend backend = new S3Backend();
        setField(backend, "s3Client", client);

        Set<DataIdentifier> expected = Set.of(new DataIdentifier("1234abc"), new DataIdentifier("1234def"));
        Set<DataIdentifier> staged = ConcurrentHashMap.newKeySet();
        staged.addAll(expected);
        Iterator<DataIdentifier> identifiers = IteratorUtils.chainedIterator(staged.iterator(), backend.getAllIdentifiers());

        // Complete the uploads after iterator creation and before either source is consumed.
        uploaded.add(S3Object.builder().key("1234-abc").build());
        uploaded.add(S3Object.builder().key("1234-def").build());
        staged.clear();

        assertEquals(expected, SetUtils.toSet(identifiers));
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
