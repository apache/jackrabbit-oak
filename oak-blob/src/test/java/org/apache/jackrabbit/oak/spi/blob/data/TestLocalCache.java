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
// copied from Apache Jackrabbit jackrabbit-data module; original class org.apache.jackrabbit.core.data.TestLocalCache
package org.apache.jackrabbit.oak.spi.blob.data;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import ch.qos.logback.core.read.ListAppender;

import junit.framework.TestCase;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.concurrent.BasicThreadFactory;
import org.junit.Assert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Testcase to test local cache.
 */
public class TestLocalCache extends TestCase {

    private static final String CACHE_DIR = "target/cache";

    private static final String TEMP_DIR = "target/temp";

    private static final String TARGET_DIR = "target";

    private static final int WAIT_SECONDS = 10;

    protected String cacheDirPath;

    protected String tempDirPath;

    /**
     * Random number generator to populate data
     */
    protected Random randomGen = new Random();

    private static final Logger LOG = LoggerFactory.getLogger(TestLocalCache.class);

    @Override
    protected void setUp() {
        try {
            cacheDirPath = CACHE_DIR + "-"
                + String.valueOf(randomGen.nextInt(9999)) + "-"
                + String.valueOf(randomGen.nextInt(9999));
            File cachedir = new File(cacheDirPath);
            for (int i = 0; i < 4 && cachedir.exists(); i++) {
                FileUtils.deleteQuietly(cachedir);
                Thread.sleep(1000);
            }
            cachedir.mkdirs();

            tempDirPath = TEMP_DIR + "-"
                + String.valueOf(randomGen.nextInt(9999)) + "-"
                + String.valueOf(randomGen.nextInt(9999));
            File tempdir = new File(tempDirPath);
            for (int i = 0; i < 4 && tempdir.exists(); i++) {
                FileUtils.deleteQuietly(tempdir);
                Thread.sleep(1000);
            }
            tempdir.mkdirs();
        } catch (Exception e) {
            LOG.error("error:", e);
            fail();
        }
    }

    @Override
    protected void tearDown() throws Exception {
        File cachedir = new File(cacheDirPath);
        for (int i = 0; i < 4 && cachedir.exists(); i++) {
            FileUtils.deleteQuietly(cachedir);
            Thread.sleep(1000);
        }

        File tempdir = new File(tempDirPath);
        for (int i = 0; i < 4 && tempdir.exists(); i++) {
            FileUtils.deleteQuietly(tempdir);
            Thread.sleep(1000);
        }
    }

    /**
     * Test to validate store retrieve in cache.
     */
    public void testStoreRetrieve() {
        try {
            AsyncUploadCache pendingFiles = new AsyncUploadCache();
            pendingFiles.init(tempDirPath, cacheDirPath, 100);
            pendingFiles.reset();
            LocalCache cache = new LocalCache(cacheDirPath, tempDirPath, 400,
                0.95, 0.70, pendingFiles);
            cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
            Random random = new Random(12345);
            byte[] data = new byte[100];
            Map<String, byte[]> byteMap = new HashMap<String, byte[]>();
            random.nextBytes(data);
            byteMap.put("a1", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a2", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a3", data);

            cache.store("a1", new ByteArrayInputStream(byteMap.get("a1")));
            cache.store("a2", new ByteArrayInputStream(byteMap.get("a2")));
            cache.store("a3", new ByteArrayInputStream(byteMap.get("a3")));
            InputStream result = cache.getIfStored("a1");
            assertEquals(new ByteArrayInputStream(byteMap.get("a1")), result);
            IOUtils.closeQuietly(result);
            result = cache.getIfStored("a2");
            assertEquals(new ByteArrayInputStream(byteMap.get("a2")), result);
            IOUtils.closeQuietly(result);
            result = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), result);
            IOUtils.closeQuietly(result);
        } catch (Exception e) {
            LOG.error("error:", e);
            fail();
        }
    }

    /**
     * Test to verify cache's purging if cache current size exceeds
     * cachePurgeTrigFactor * size.
     */
    public void testAutoPurge() {
        try {
            AsyncUploadCache pendingFiles = new AsyncUploadCache();
            pendingFiles.init(tempDirPath, cacheDirPath, 100);
            pendingFiles.reset();
            LocalCache cache = new LocalCache(cacheDirPath, tempDirPath, 400,
                0.95, 0.70, pendingFiles);
            cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
            Random random = new Random(12345);
            byte[] data = new byte[100];
            Map<String, byte[]> byteMap = new HashMap<String, byte[]>();
            random.nextBytes(data);
            byteMap.put("a1", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a2", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a3", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a4", data);

            cache.store("a1", new ByteArrayInputStream(byteMap.get("a1")));
            cache.store("a2", new ByteArrayInputStream(byteMap.get("a2")));
            cache.store("a3", new ByteArrayInputStream(byteMap.get("a3")));

            InputStream result = cache.getIfStored("a1");
            assertEquals(new ByteArrayInputStream(byteMap.get("a1")), result);
            IOUtils.closeQuietly(result);
            result = cache.getIfStored("a2");
            assertEquals(new ByteArrayInputStream(byteMap.get("a2")), result);
            IOUtils.closeQuietly(result);
            result = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), result);
            IOUtils.closeQuietly(result);

            data = new byte[90];
            random.nextBytes(data);
            byteMap.put("a4", data);
            // storing a4 should purge cache
            cache.store("a4", new ByteArrayInputStream(byteMap.get("a4")));
            awaitPurge(cache);

            result = cache.getIfStored("a1");
            assertNull("a1 should be null", result);
            IOUtils.closeQuietly(result);

            result = cache.getIfStored("a2");
            assertNull("a2 should be null", result);
            IOUtils.closeQuietly(result);

            result = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), result);
            IOUtils.closeQuietly(result);

            result = cache.getIfStored("a4");
            assertEquals(new ByteArrayInputStream(byteMap.get("a4")), result);
            IOUtils.closeQuietly(result);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a5", data);
            cache.store("a5", new ByteArrayInputStream(byteMap.get("a5")));
            result = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), result);
            IOUtils.closeQuietly(result);
        } catch (Exception e) {
            LOG.error("error:", e);
            fail();
        }
    }

    /**
     * Test to verify cache's purging if cache current size exceeds
     * cachePurgeTrigFactor * size.
     */
    public void testAutoPurgeWithPendingUpload() {
        try {
            AsyncUploadCache pendingFiles = new AsyncUploadCache();
            pendingFiles.init(tempDirPath, cacheDirPath, 100);
            pendingFiles.reset();
            LocalCache cache = new LocalCache(cacheDirPath, tempDirPath, 400,
                0.95, 0.70, pendingFiles);
            cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
            Random random = new Random(12345);
            byte[] data = new byte[125];
            Map<String, byte[]> byteMap = new HashMap<String, byte[]>();
            random.nextBytes(data);
            byteMap.put("a1", data);

            data = new byte[125];
            random.nextBytes(data);
            byteMap.put("a2", data);

            data = new byte[125];
            random.nextBytes(data);
            byteMap.put("a3", data);

            data = new byte[100];
            random.nextBytes(data);
            byteMap.put("a4", data);
            File tempDir = new File(tempDirPath);
            File f = File.createTempFile("test", "tmp", tempDir);
            FileOutputStream fos = new FileOutputStream(f);
            fos.write(byteMap.get("a1"));
            fos.close();
            AsyncUploadCacheResult result = cache.store("a1", f, true);
            assertTrue("should be able to add to pending upload",
                result.canAsyncUpload());

            f = File.createTempFile("test", "tmp", tempDir);
            fos = new FileOutputStream(f);
            fos.write(byteMap.get("a2"));
            fos.close();
            result = cache.store("a2", f, true);
            assertTrue("should be able to add to pending upload",
                result.canAsyncUpload());

            f = File.createTempFile("test", "tmp", tempDir);
            fos = new FileOutputStream(f);
            fos.write(byteMap.get("a3"));
            fos.close();
            result = cache.store("a3", f, true);
            assertTrue("should be able to add to pending upload",
                result.canAsyncUpload());

            InputStream inp = cache.getIfStored("a1");
            assertEquals(new ByteArrayInputStream(byteMap.get("a1")), inp);
            IOUtils.closeQuietly(inp);
            inp = cache.getIfStored("a2");
            assertEquals(new ByteArrayInputStream(byteMap.get("a2")), inp);
            IOUtils.closeQuietly(inp);
            inp = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), inp);
            IOUtils.closeQuietly(inp);

            data = new byte[90];
            random.nextBytes(data);
            byteMap.put("a4", data);

            f = File.createTempFile("test", "tmp", tempDir);
            fos = new FileOutputStream(f);
            fos.write(byteMap.get("a4"));
            fos.close();

            result = cache.store("a4", f, true);
            assertFalse("should not be able to add to pending upload",
                result.canAsyncUpload());
            awaitPurge(cache);

            inp = cache.getIfStored("a1");
            assertEquals(new ByteArrayInputStream(byteMap.get("a1")), inp);
            IOUtils.closeQuietly(inp);
            inp = cache.getIfStored("a2");
            assertEquals(new ByteArrayInputStream(byteMap.get("a2")), inp);
            IOUtils.closeQuietly(inp);
            inp = cache.getIfStored("a3");
            assertEquals(new ByteArrayInputStream(byteMap.get("a3")), inp);
            IOUtils.closeQuietly(inp);
            inp = cache.getIfStored("a4");
            assertNull("a4 should be null", inp);
        } catch (Exception e) {
            LOG.error("error:", e);
            fail();
        }
    }

    public void testStartupPreservesForegroundRecency() throws Exception {
        Path directory = Path.of(cacheDirPath).toAbsolutePath();
        Path first = Files.write(directory.resolve("a1"), new byte[100]);
        Path replaced = Files.write(directory.resolve("replaced"), new byte[100]);
        try (StartupScanPause pause = new StartupScanPause(directory)) {
            LocalCache cache = createPurgeCache();
            try {
                pause.awaitSnapshot();
                Assert.assertThrows(TimeoutException.class, () -> cache.awaitInitialization(0, TimeUnit.SECONDS));
                store(cache, "a1", 100);
                store(cache, "a2", 100);
                store(cache, "a3", 100);
                Files.delete(replaced);
                Files.createDirectory(replaced);
                try (InputStream read = cache.getIfStored("a3")) {
                    assertNotNull(read);
                    FileTime original = FileTime.from(Instant.parse("2020-01-01T00:00:00Z"));
                    Files.setLastModifiedTime(first, original);

                    pause.release();
                    cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
                    Files.delete(replaced);
                    assertNull("A scanned path that became a directory must not be indexed",
                            cache.getFileLength("replaced"));
                    FileTime afterStartup = Files.getLastModifiedTime(first);
                    store(cache, "a4", 90);
                    awaitPurge(cache);

                    assertFalse("a1 was least recently used", Files.exists(first));
                    assertFalse("a2 was next least recently used", Files.exists(directory.resolve("a2")));
                    assertTrue(Files.exists(directory.resolve("a4")));
                    assertEquals("Previously opened cache stream", 100, read.readAllBytes().length);
                    assertEquals("Startup must preserve the timestamp", original, afterStartup);
                }
            } finally {
                pause.release();
                cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    public void testStartupTriggersPurgeFromRestoredFiles() throws Exception {
        Path directory = Path.of(cacheDirPath);
        FileTime original = FileTime.from(Instant.parse("2020-01-01T00:00:00Z"));
        for (int i = 1; i <= 4; i++) {
            Path file = Files.write(directory.resolve("a" + i), new byte[100]);
            Files.setLastModifiedTime(file, original);
        }

        LocalCache cache = createPurgeCache();
        cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
        awaitPurge(cache);

        try (var files = Files.list(directory)) {
            var survivors = files.toList();
            assertEquals("Startup alone must purge 400 bytes down to the 280-byte bound", 2, survivors.size());
            for (Path file : survivors) {
                assertEquals("Restoration must preserve the timestamp", original, Files.getLastModifiedTime(file));
            }
        }
    }

    public void testStartupRestoresFilesWhilePurgeIsScheduled() throws Exception {
        Path directory = Path.of(cacheDirPath).toAbsolutePath();
        for (int i = 1; i <= 3; i++) {
            Files.write(directory.resolve("a" + i), new byte[100]);
        }

        LocalCache cache;
        try (StartupScanPause pause = new StartupScanPause(directory)) {
            cache = createPurgeCache();
            try {
                pause.awaitSnapshot();
                // Hold purge mode open to model a purge worker that has been scheduled but has not run.
                cache.setPurgeMode(true);
            } finally {
                pause.release();
                try {
                    cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
                } finally {
                    cache.setPurgeMode(false);
                }
            }
        }

        store(cache, "a4", 90);
        awaitPurge(cache);
        try (var files = Files.list(directory)) {
            assertEquals("Restored files must count toward the next purge", 2L, files.count());
        }
        assertTrue(Files.exists(directory.resolve("a4")));
    }

    public void testOversizedStartupPreservesForegroundReadsAndPurgesOnce() throws Exception {
        Path directory = Path.of(cacheDirPath).toAbsolutePath();
        for (int i = 0; i < 24; i++) {
            Files.write(directory.resolve("cold" + i), new byte[100]);
        }
        AtomicInteger purges = new AtomicInteger();
        try (StartupScanPause pause = new StartupScanPause(directory)) {
            LocalCache cache = new LocalCache(cacheDirPath, tempDirPath, 400, 0.95, 0.70, createPendingUploadCache()) {
                @Override
                synchronized void setPurgeMode(boolean purgeMode) {
                    super.setPurgeMode(purgeMode);
                    if (purgeMode) {
                        purges.incrementAndGet();
                    }
                }
            };
            try {
                pause.awaitSnapshot();
                try (InputStream stored = cache.store("new", new ByteArrayInputStream(new byte[70]));
                     InputStream existing = cache.getIfStored("cold0")) {
                    assertNotNull(existing);
                    pause.release();
                    cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
                    awaitPurge(cache);
                    assertEquals(70, stored.readAllBytes().length);
                    assertEquals(100, existing.readAllBytes().length);
                }
                assertEquals("An oversized startup should schedule one purge", 1, purges.get());
                try (var files = Files.list(directory)) {
                    assertEquals("The 280-byte resize target leaves room for one cold file", 3L, files.count());
                }
            } finally {
                pause.release();
                cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS);
                awaitPurge(cache);
            }
        }
    }

    public void testStartupReportsFailure() throws Exception {
        Path missing = Path.of(cacheDirPath).resolve("missing");
        var cacheLogger = (ch.qos.logback.classic.Logger) LocalCache.LOG;
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        cacheLogger.addAppender(appender);
        try {
            LocalCache cache = new LocalCache(missing.toString(), tempDirPath, 400, 0.95, 0.70, null);
            ExecutionException failure = Assert.assertThrows(ExecutionException.class,
                    () -> cache.awaitInitialization(WAIT_SECONDS, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getMessage().contains(missing.toString()));
        } finally {
            cacheLogger.detachAppender(appender);
            appender.stop();
        }
        assertTrue("Asynchronous startup failures must identify the affected directory",
                appender.list.stream().anyMatch(event -> event.getLevel() == Level.ERROR
                        && event.getFormattedMessage().contains(missing.toString())
                        && event.getThrowableProxy() != null));
    }

    private static final class StartupScanPause extends UnsynchronizedAppenderBase<ILoggingEvent>
            implements AutoCloseable {
        private final CountDownLatch scanned = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private final ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LocalCache.LOG;
        private final String scanMessage;

        private StartupScanPause(Path directory) {
            scanMessage = "directoryPath = " + directory.toString().replace('\\', '/');
            start();
            logger.addAppender(this);
        }

        @Override
        protected void append(ILoggingEvent event) {
            // The startup job logs this path after taking its directory snapshot.
            if (scanMessage.equals(event.getFormattedMessage())) {
                scanned.countDown();
                try {
                    assertTrue("Startup scan was not released", resume.await(WAIT_SECONDS, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        }

        private void awaitSnapshot() throws InterruptedException {
            assertTrue("Startup did not enumerate the cache", scanned.await(WAIT_SECONDS, TimeUnit.SECONDS));
        }

        private void release() {
            resume.countDown();
        }

        @Override
        public void close() {
            release();
            logger.detachAppender(this);
            stop();
        }
    }

    private LocalCache createPurgeCache() throws IOException, ClassNotFoundException {
        return new LocalCache(cacheDirPath, tempDirPath, 400, 0.95, 0.70, createPendingUploadCache());
    }

    private AsyncUploadCache createPendingUploadCache() throws IOException, ClassNotFoundException {
        AsyncUploadCache pendingFiles = new AsyncUploadCache();
        pendingFiles.init(tempDirPath, cacheDirPath, 100);
        pendingFiles.reset();
        return pendingFiles;
    }

    private static void store(LocalCache cache, String key, int size) throws IOException {
        try (InputStream stored = cache.store(key, new ByteArrayInputStream(new byte[size]))) {
            assertNotNull(stored);
        }
    }

    private static void awaitPurge(LocalCache cache) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (cache.isInPurgeMode() && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertFalse("Cache purge did not finish", cache.isInPurgeMode());
    }

    /**
     * Test concurrent {@link LocalCache} initialization with storing
     * {@link LocalCache}
     */
    public void testConcurrentInitWithStore() {
        try {
            AsyncUploadCache pendingFiles = new AsyncUploadCache();
            pendingFiles.init(tempDirPath, cacheDirPath, 100);
            pendingFiles.reset();
            LocalCache cache = new LocalCache(cacheDirPath, tempDirPath,
                10000000, 0.95, 0.70, pendingFiles);
            Random random = new Random(12345);
            int fileUploads = 1000;
            Map<String, byte[]> byteMap = new HashMap<String, byte[]>(
                fileUploads);
            byte[] data;
            for (int i = 0; i < fileUploads; i++) {
                data = new byte[100];
                random.nextBytes(data);
                String key = "a" + i;
                byteMap.put(key, data);
                cache.store(key, new ByteArrayInputStream(byteMap.get(key)));
            }
            cache.close();

            ExecutorService executor = Executors.newFixedThreadPool(10,
                    BasicThreadFactory.builder().namingPattern("localcache-store-worker-%d").build());
            cache = new LocalCache(cacheDirPath, tempDirPath, 10000000, 0.95,
                0.70, pendingFiles);
            executor.execute(new StoreWorker(cache, byteMap));
            executor.shutdown();
            while (!executor.awaitTermination(15, TimeUnit.SECONDS)) {
            }
        } catch (Exception e) {
            LOG.error("error:", e);
            fail();
        }
    }

    private class StoreWorker implements Runnable {
        Map<String, byte[]> byteMap;

        LocalCache cache;

        Random random;

        private StoreWorker(LocalCache cache, Map<String, byte[]> byteMap) {
            this.byteMap = byteMap;
            this.cache = cache;
            random = new Random(byteMap.size());
        }

        public void run() {
            try {
                for (int i = 0; i < 100; i++) {
                    String key = "a" + random.nextInt(byteMap.size());
                    LOG.debug("key=" + key);
                    cache.store(key, new ByteArrayInputStream(byteMap.get(key)));
                }
            } catch (Exception e) {
                LOG.error("error:", e);
                fail();
            }
        }
    }

    /**
     * Assert two inputstream
     */
    protected void assertEquals(InputStream a, InputStream b)
                    throws IOException {
        while (true) {
            int ai = a.read();
            int bi = b.read();
            assertEquals(ai, bi);
            if (ai < 0) {
                break;
            }
        }
        IOUtils.closeQuietly(a);
        IOUtils.closeQuietly(b);
    }

}
