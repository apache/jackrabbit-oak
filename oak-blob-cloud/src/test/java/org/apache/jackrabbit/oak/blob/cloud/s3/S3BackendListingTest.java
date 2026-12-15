/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.jackrabbit.oak.blob.cloud.s3;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Field;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.jackrabbit.core.data.DataIdentifier;
import org.apache.jackrabbit.core.data.DataRecord;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.junit.Assert;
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

/**
 * Tests lazy pagination in {@link S3Backend}.
 */
public class S3BackendListingTest {

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void getAllIdentifiersDuringUploadHandoff() throws Exception {
        List<S3Object> uploaded = new ArrayList<>();
        List<Integer> listedObjectCounts = new ArrayList<>();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class))).thenAnswer(call -> {
            listedObjectCounts.add(uploaded.size());
            return ListObjectsV2Response.builder().contents(ImmutableList.copyOf(uploaded)).build();
        });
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
        Mockito.doAnswer(call -> {
            pendingUploads.add(call.getArgument(0));
            return null;
        }).when(uploadExecutor).execute(Mockito.any());
        S3DataStore dataStore = new S3DataStore() {
            {
                listeningExecutor = MoreExecutors.listeningDecorator(uploadExecutor);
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
            Assert.assertEquals(2, pendingUploads.size());

            Iterator<DataIdentifier> identifiers = dataStore.getAllIdentifiers();
            Assert.assertTrue(identifiers.hasNext());

            // Complete both uploads while the combined iterator is still on staging.
            pendingUploads.forEach(Runnable::run);
            Assert.assertEquals(ImmutableSet.of(first, second), ImmutableSet.copyOf(identifiers));
            Assert.assertEquals(ImmutableList.of(2), listedObjectCounts);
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
        Map<String, ListObjectsV2Response> pages = ImmutableMap.of(
                "", ListObjectsV2Response.builder().contents(first, metadata)
                        .isTruncated(true).nextContinuationToken("empty").build(),
                "empty", ListObjectsV2Response.builder().isTruncated(true).nextContinuationToken("last").build(),
                "last", ListObjectsV2Response.builder().contents(second).isTruncated(false).build());
        List<String> tokens = new ArrayList<>();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class))).thenAnswer(call -> {
            ListObjectsV2Request request = call.getArgument(0);
            Assert.assertEquals("listing-test", request.bucket());
            Assert.assertEquals(Integer.valueOf(2), request.maxKeys());
            String token = Objects.toString(request.continuationToken(), "");
            tokens.add(token);
            ListObjectsV2Response page = pages.get(token);
            Assert.assertNotNull("Unexpected continuation token " + token, page);
            return page;
        });
        S3Backend backend = createListingBackend(client);

        DataIdentifier firstId = new DataIdentifier("1234abc");
        DataIdentifier secondId = new DataIdentifier("1234def");
        Iterator<DataIdentifier> identifiers = backend.getAllIdentifiers();
        Assert.assertTrue(tokens.isEmpty());
        Assert.assertEquals(firstId, identifiers.next());
        Assert.assertEquals(ImmutableList.of(""), tokens);
        Assert.assertEquals(ImmutableList.of(secondId), ImmutableList.copyOf(identifiers));
        Assert.assertEquals(ImmutableList.of("", "empty", "last"), tokens);

        tokens.clear();
        Iterator<DataRecord> records = backend.getAllRecords();
        Assert.assertTrue(tokens.isEmpty());
        DataRecord firstRecord = records.next();
        Assert.assertEquals(ImmutableList.of(""), tokens);
        Assert.assertEquals(firstId, firstRecord.getIdentifier());
        Assert.assertEquals(11, firstRecord.getLength());
        DataRecord secondRecord = records.next();
        Assert.assertEquals(secondId, secondRecord.getIdentifier());
        Assert.assertEquals(22, secondRecord.getLength());
        Assert.assertEquals(modified.toEpochMilli(), secondRecord.getLastModified());
        Assert.assertFalse(records.hasNext());
        Assert.assertEquals(ImmutableList.of("", "empty", "last"), tokens);
    }

    @Test
    public void firstPageFailureSurfacesDuringIteration() throws Exception {
        S3Exception failure = (S3Exception) S3Exception.builder().statusCode(503).build();
        S3Client client = Mockito.mock(S3Client.class);
        Mockito.when(client.listObjectsV2(Mockito.any(ListObjectsV2Request.class))).thenThrow(failure);
        S3Backend backend = createListingBackend(client);

        Iterator<DataIdentifier> identifiers = backend.getAllIdentifiers();
        Iterator<DataRecord> records = backend.getAllRecords();
        assertPageFailure(identifiers, failure);
        assertPageFailure(records, failure);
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
        Assert.assertEquals(new DataIdentifier("1234abc"), identifiers.next());
        assertPageFailure(identifiers, failure);
    }

    private static void assertPageFailure(Iterator<?> iterator, S3Exception failure) {
        try {
            iterator.hasNext();
            Assert.fail("Expected S3 listing failure");
        } catch (S3Exception e) {
            Assert.assertSame(failure, e);
        }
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

    private static void setField(S3Backend backend, String fieldName, Object value) throws Exception {
        Field field = S3Backend.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(backend, value);
    }
}
