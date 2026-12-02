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
package org.apache.jackrabbit.oak.segment.azure.tool;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import com.azure.storage.blob.BlobContainerClient;
import org.apache.jackrabbit.oak.segment.remote.persistentcache.PersistentCacheType;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AzureCompactCacheTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void closesAsyncSourceCacheWhenCompactionCannotOpenTheDestination() {
        Path cache = folder.getRoot().toPath().resolve("cache");
        BlobContainerClient target = mock(BlobContainerClient.class);
        IllegalStateException failure = new IllegalStateException("Test destination manifest failure");
        when(target.getBlobClient("target/manifest")).thenThrow(failure);
        Set<Thread> originalThreads = Thread.getAllStackTraces().keySet();

        AzureCompact compact = AzureCompact.builder()
                .withSourceBlobContainerClient(mock(BlobContainerClient.class))
                .withDestinationBlobContainerClient(target)
                .withRootPrefix("source")
                .withTargetRootPrefix("target")
                .withPersistentCacheType(PersistentCacheType.ASYNC)
                .withPersistentCachePath(cache.toString())
                .withPersistentCacheSizeGb(1)
                .build();

        assertSame(failure, assertThrows(IllegalStateException.class, compact::run));
        assertTrue(Files.isDirectory(cache.resolve("00")));
        assertTrue("Azure compaction left cache writers running", Thread.getAllStackTraces().keySet().stream()
                .noneMatch(thread -> thread.getName().startsWith("disk-cache-writer-") && !originalThreads.contains(thread)));
    }
}
