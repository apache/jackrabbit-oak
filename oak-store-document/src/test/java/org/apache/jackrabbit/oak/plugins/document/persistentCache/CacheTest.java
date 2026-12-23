/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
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
package org.apache.jackrabbit.oak.plugins.document.persistentCache;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;

import org.apache.commons.io.FileUtils;
import org.apache.jackrabbit.oak.cache.CacheLIRS;
import org.apache.jackrabbit.oak.cache.api.Cache;
import org.apache.jackrabbit.oak.commons.junit.LogCustomizer;
import org.apache.jackrabbit.oak.plugins.document.DocumentNodeStore;
import org.apache.jackrabbit.oak.plugins.document.DocumentNodeStoreBuilder;
import org.apache.jackrabbit.oak.plugins.document.Path;
import org.apache.jackrabbit.oak.plugins.document.PathRev;
import org.apache.jackrabbit.oak.plugins.document.Revision;
import org.apache.jackrabbit.oak.plugins.document.RevisionVector;
import org.apache.jackrabbit.oak.plugins.document.memory.MemoryDocumentStore;
import org.apache.jackrabbit.oak.plugins.document.util.StringValue;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.event.Level;

public class CacheTest {

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void rebuildsIncompatibleCacheGenerationsOnRestart() throws Exception {
        File directory = temporaryFolder.newFolder();
        var oldReadGeneration = new File(directory, "cache-0.data").toPath();
        var oldWriteGeneration = new File(directory, "cache-1.data").toPath();
        copyFormat2Cache(oldReadGeneration.toFile());
        Files.copy(oldReadGeneration, oldWriteGeneration);
        var unrelatedFile = new File(directory, "repository.mv.db").toPath();
        Files.writeString(unrelatedFile, "untouched");

        MemoryDocumentStore backend = new MemoryDocumentStore();
        String cachePath = directory.getAbsolutePath();
        DocumentNodeStoreBuilder<?> builder = new DocumentNodeStoreBuilder<>()
                .setDocumentStore(backend).setAsyncDelay(0).setPersistentCache(null);
        DocumentNodeStore beforeUpgrade = builder.build();
        try {
            NodeBuilder root = beforeUpgrade.getRoot().builder();
            root.child("content");
            beforeUpgrade.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
        } finally {
            beforeUpgrade.dispose();
        }

        DocumentNodeStoreBuilder<?> upgradeBuilder = new DocumentNodeStoreBuilder<>()
                .setDocumentStore(backend).setAsyncDelay(0).setPersistentCache(cachePath);
        DocumentNodeStore upgraded = upgradeBuilder.build();
        try {
            assertTrue(upgraded.getRoot().hasChildNode("content"));
            PersistentCache cache = upgradeBuilder.getPersistentCache();
            CacheMap<String, String> map = cache.openMap(1, "test", null);
            assertNull(map.get("key"));
            map.put("key", "rebuilt");
            assertEquals("rebuilt", map.get("key"));
            assertFalse(Files.exists(oldReadGeneration));
            assertEquals("untouched", Files.readString(unrelatedFile));
            assertEquals(0, cache.getExceptionCount());
        } finally {
            upgraded.dispose();
        }

        DocumentNodeStoreBuilder<?> restartBuilder = new DocumentNodeStoreBuilder<>()
                .setDocumentStore(backend).setAsyncDelay(0).setPersistentCache(cachePath);
        DocumentNodeStore restarted = restartBuilder.build();
        try {
            assertTrue(restarted.getRoot().hasChildNode("content"));
            PersistentCache cache = restartBuilder.getPersistentCache();
            assertEquals("rebuilt", cache.<String, String>openMap(1, "test", null).get("key"));
            assertEquals(0, cache.getExceptionCount());
        } finally {
            restarted.dispose();
        }
    }

    @Test
    public void replacesReadOnlyIncompatibleWriteGenerationOnRestart() throws Exception {
        File directory = temporaryFolder.newFolder();
        File oldGeneration = new File(directory, "cache-0.data");
        copyFormat2Cache(oldGeneration);
        try {
            assumeTrue("The filesystem must support a read-only file in a writable directory",
                    Files.isWritable(directory.toPath()) && oldGeneration.setReadOnly()
                            && !Files.isWritable(oldGeneration.toPath()));

            PersistentCache upgraded = new PersistentCache(directory.getAbsolutePath());
            try {
                upgraded.<String, String>openMap(1, "test", null).put("key", "rebuilt");
                assertEquals(0, upgraded.getExceptionCount());
            } finally {
                upgraded.close();
            }

            PersistentCache restarted = new PersistentCache(directory.getAbsolutePath());
            try {
                assertEquals("rebuilt", restarted.<String, String>openMap(1, "test", null).get("key"));
                assertEquals(0, restarted.getExceptionCount());
                assertTrue(oldGeneration.exists());
                assertFalse(Files.isWritable(oldGeneration.toPath()));
            } finally {
                restarted.close();
            }
        } finally {
            oldGeneration.setWritable(true);
        }
    }

    @Test
    public void keepsCompatibleReadGenerationWhenReadOnlyIncompatibleWriteGenerationIsSkipped() throws Exception {
        File directory = temporaryFolder.newFolder();
        PersistentCache current = new PersistentCache(directory.getAbsolutePath());
        try {
            current.<String, String>openMap(0, "test", null).put("key", "current");
        } finally {
            current.close();
        }
        File compatibleGeneration = new File(directory, "cache-0.data");
        File incompatibleGeneration = new File(directory, "cache-1.data");
        copyFormat2Cache(incompatibleGeneration);
        try {
            assumeTrue("The filesystem must support a read-only file in a writable directory",
                    Files.isWritable(directory.toPath()) && incompatibleGeneration.setReadOnly()
                            && !Files.isWritable(incompatibleGeneration.toPath()));

            PersistentCache upgraded = new PersistentCache(directory.getAbsolutePath());
            try {
                assertEquals("current", upgraded.<String, String>openMap(0, "test", null).get("key"));
                upgraded.<String, String>openMap(2, "test", null).put("key", "rebuilt");
                assertEquals(0, upgraded.getExceptionCount());
            } finally {
                upgraded.close();
            }

            PersistentCache restarted = new PersistentCache(directory.getAbsolutePath());
            try {
                assertEquals("rebuilt", restarted.<String, String>openMap(2, "test", null).get("key"));
                assertEquals(0, restarted.getExceptionCount());
                assertFalse(compatibleGeneration.exists());
                assertTrue(incompatibleGeneration.exists());
            } finally {
                restarted.close();
            }
        } finally {
            incompatibleGeneration.setWritable(true);
        }
    }

    private void copyFormat2Cache(File destination) throws IOException {
        // H2 2.1.214 wrote this format-2 store with the map "test" and entry "key" -> "old".
        try (InputStream fixture = getClass().getResourceAsStream("mvstore-format-2.data")) {
            Files.copy(fixture, destination.toPath());
        }
    }

    @Test
    public void recoverIfCorrupt() throws Exception {
        String expectedWarning = "Too many re-opens";
        LogCustomizer lc = LogCustomizer.forLogger(CacheMap.class).enable(Level.WARN).contains(expectedWarning).create();

        try {
            lc.starting();

            FileUtils.deleteDirectory(new File("target/cacheTest"));
            new File("target/cacheTest").mkdirs();
            FileOutputStream out = new FileOutputStream("target/cacheTest/cache-0.data");
            out.write("corrupt".getBytes());
            out.close();
            PersistentCache pCache = new PersistentCache("target/cacheTest");
            Cache<PathRev, StringValue> map = pCache.wrap(null, null,
                    (new CacheLIRS.Builder<PathRev, StringValue>().maximumSize(1).build()).asOakCache(),
                    CacheType.DIFF);
            String largeString = new String(new char[1024 * 1024]);
            for (int counter = 0; counter < 10; counter++) {
                long end = System.currentTimeMillis() + 100;
                while (System.currentTimeMillis() < end) {
                    Thread.yield();
                }
                for (int i = 0; i < 100; i++) {
                    PathRev k = new PathRev(Path.fromString("/" + counter), new RevisionVector(new Revision(0, 0, i)));
                    map.getIfPresent(k);
                    map.put(k, new StringValue(largeString));
                }
            }
            assertTrue("Exceptions: " + pCache.getExceptionCount(), 
                    pCache.getExceptionCount() < 100);

            assertTrue("WARN level log should contain one entry containing '" + expectedWarning + "'", lc.getLogs().size() == 1);
        }
        finally {
            lc.finished();
        }
    }

    @Test
    public void closeAlways() throws Exception {
        FileUtils.deleteDirectory(new File("target/cacheTest"));
        PersistentCache cache = new PersistentCache("target/cacheTest,manualCommit");
        CacheMap<String, String> map = cache.openMap(0, "test", null);
        // break the map by calling interrupt
        Thread.currentThread().interrupt();
        map.put("hello", "world");
        cache.close();
        assertFalse(Thread.interrupted());
    }

    @Test
    public void deleteOldAtStartup() throws Exception {
        FileUtils.deleteDirectory(new File("target/cacheTest"));
        new File("target/cacheTest").mkdirs();
        new File("target/cacheTest/cache-0.data").createNewFile();
        new File("target/cacheTest/cache-1.data").createNewFile();
        new File("target/cacheTest/cache-2.data").createNewFile();
        new File("target/cacheTest/cache-3.data").createNewFile();
        PersistentCache cache = new PersistentCache("target/cacheTest");
        cache.close();
        assertFalse(new File("target/cacheTest/cache-0.data").exists());
        assertFalse(new File("target/cacheTest/cache-1.data").exists());
        assertTrue(new File("target/cacheTest/cache-2.data").exists());
        assertTrue(new File("target/cacheTest/cache-3.data").exists());
    }

    @Test
    @Ignore
    public void interrupt() throws Exception {
        FileUtils.deleteDirectory(new File("target/cacheTest"));
        PersistentCache cache = new PersistentCache("target/cacheTest,size=1,-compress");
        try {
            CacheMap<String, String> m1 = cache.openMap(0, "m1", null);
            CacheMap<String, String> m2 = cache.openMap(0, "test", null);
            
            // the cache file was opened once so far
            assertEquals(1, cache.getOpenCount());
            
            // we store 20 mb of data, to ensure not all data is kept in memory
            String largeString = new String(new char[1024 * 1024]);
            int count = 10;
            for (int i = 0; i < count; i++) {
                m1.put("x" + i, largeString);
                m2.put("y" + i, largeString);
            }

            // interrupt the thread, which will cause the FileChannel
            // to be closed in the next read operation
            Thread.currentThread().interrupt();

            // this will force at least one read operation,
            // which should re-open the maps
            for (int i = 0; i < count; i++) {
                m1.get("x" + i);
                m2.get("y" + i);
            }

            assertEquals(2, cache.getOpenCount());

            // re-opening will clear the interrupt flag
            assertFalse(Thread.interrupted());
            
        } finally {
            cache.close();
        }
    }
    
}
