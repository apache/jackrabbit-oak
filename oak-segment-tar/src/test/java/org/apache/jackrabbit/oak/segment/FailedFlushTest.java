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
package org.apache.jackrabbit.oak.segment;

import org.apache.commons.lang3.RandomStringUtils;
import java.nio.ByteBuffer;
import org.apache.jackrabbit.oak.plugins.blob.BlobStoreBlob;
import org.apache.jackrabbit.oak.segment.file.FileStore;
import org.apache.jackrabbit.oak.segment.file.FileStoreBuilder;
import org.apache.jackrabbit.oak.segment.file.ReadOnlyFileStore;
import org.apache.jackrabbit.oak.segment.file.tar.SegmentTarManager;
import org.apache.jackrabbit.oak.segment.file.tar.SegmentTarWriter;
import org.apache.jackrabbit.oak.segment.file.tar.TarPersistence;
import org.apache.jackrabbit.oak.segment.spi.monitor.FileStoreMonitor;
import org.apache.jackrabbit.oak.segment.spi.monitor.IOMonitor;
import org.apache.jackrabbit.oak.segment.spi.monitor.RemoteStoreMonitor;
import org.apache.jackrabbit.oak.segment.spi.persistence.SegmentArchiveManager;
import org.apache.jackrabbit.oak.segment.spi.persistence.SegmentArchiveWriter;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.jetbrains.annotations.NotNull;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.jackrabbit.oak.segment.DefaultSegmentWriterBuilder.defaultSegmentWriterBuilder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FailedFlushTest {

    private DefaultSegmentWriter writer;

    @Rule
    public TemporaryFolder folder = new TemporaryFolder(new File("target"));

    private final RandomStringUtils randomStrings = RandomStringUtils.insecure();
    private FileStore store;
    private boolean failAfterSegmentWrite = false;
    private boolean failBeforeSegmentWrite = false;
    private boolean blockAppend;
    private final CountDownLatch appendStarted = new CountDownLatch(1);
    private final CountDownLatch resumeAppend = new CountDownLatch(1);
    private final Map<UUID, Set<Integer>> segmentId2Size = new HashMap<>();

    @Before
    public void setUp() throws Exception {
        store = createFileStore();
        writer = defaultSegmentWriterBuilder("test").build(store);
    }

    @Test
    public void repeatedFlushFailure() throws Exception {
        WriterCacheManager.Default cacheManager = new WriterCacheManager.Default();
        writer = defaultSegmentWriterBuilder("retry").withoutWriterPool().with(cacheManager).build(store);
        Cache<String, RecordId> sharedCache = cacheManager.getStringCache(0);
        String value = "publish on retry";
        RecordId original = writer.writeString(value);
        for (int i = 0; i < 1000; i++) {
            writer.writeString(randomStrings.nextAlphanumeric(16));
        }

        // Repeatedly fail flush before segment write to provoke OAK-11807.
        // Without the fix, SegmentBufferWriter.flush() will end up in a
        // state where any further flush will fail with an IllegalStateException
        // saying "Too much data for a segment".
        failBeforeSegmentWrite = true;
        for (int i = 0; i < 100; i++) {
            try {
                writer.flush();
                fail("This flush must fail");
            } catch (IOException e) {
                // expected
            }
        }
        assertNull(sharedCache.get(value));
        failBeforeSegmentWrite = false;

        // Without the fix for OAK-11807 this flush would continue to
        // fail with an IllegalStateException.
        writer.flush();
        assertEquals(original, sharedCache.get(value));
    }

    @Test
    public void flushTwiceAfterSegmentStored() throws Exception {
        for (int i = 0; i < 10; i++) {
            writer.writeString(randomStrings.nextAlphanumeric(16));
        }

        failAfterSegmentWrite = true;
        try {
            writer.flush();
            fail("This flush must fail");
        } catch (IOException e) {
            // expected
        }
        failAfterSegmentWrite = false;
        writer.flush();

        // expect two segments:
        // - first segment written by FileStore with initial node
        // - second segment written by this test
        // TarPersistence counts duplicate segments as one segment
        assertEquals(2, store.getSegmentCount());
        for (Map.Entry<UUID, Set<Integer>> entry : segmentId2Size.entrySet()) {
            UUID segmentId = entry.getKey();
            Set<Integer> sizes = entry.getValue();
            assertEquals("Same segment (" + segmentId + ") with different sizes: " + sizes, 1, sizes.size());
        }
    }

    @Test
    public void sharedCacheRejectsDetachedBufferDuringAndAfterFailedAppend() throws Exception {
        WriterCacheManager.Default cacheManager = new WriterCacheManager.Default();
        DefaultSegmentWriter producer = defaultSegmentWriterBuilder("producer").withWriterPool()
                .with(cacheManager.withAccessTracking("WRITE", StatisticsProvider.NOOP)).build(store);
        DefaultSegmentWriter consumer = defaultSegmentWriterBuilder("consumer")
                .with(cacheManager.withAccessTracking("COMPACT", StatisticsProvider.NOOP)).build(store);
        RecordId during = producer.writeString("during");
        RecordId after = producer.writeString("after");
        failBeforeSegmentWrite = true;
        blockAppend = true;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Void> flush = executor.submit(() -> {
                producer.flush();
                return null;
            });
            assertTrue(appendStarted.await(10, TimeUnit.SECONDS));
            Future<RecordId> lookup = executor.submit(() -> consumer.writeString("during"));
            assertNotEquals(during, lookup.get(10, TimeUnit.SECONDS));
            resumeAppend.countDown();
            ExecutionException failure = assertThrows(ExecutionException.class, () -> flush.get(10, TimeUnit.SECONDS));
            assertEquals("Simulated failure before segment write", failure.getCause().getMessage());
            assertNull(cacheManager.getStringCache(0).get("after"));
            assertNotEquals(after, consumer.writeString("after"));
        } finally {
            resumeAppend.countDown();
            executor.shutdownNow();
        }
        failBeforeSegmentWrite = false;
        consumer.flush();
    }

    @Test
    public void longBlobIdCanBeWrittenAfterFailedAppend() throws Exception {
        WriterCacheManager.Default cacheManager = new WriterCacheManager.Default();
        DefaultSegmentWriter producer = defaultSegmentWriterBuilder("producer").withWriterPool()
                .with(cacheManager).build(store);
        DefaultSegmentWriter consumer = defaultSegmentWriterBuilder("consumer").with(cacheManager).build(store);
        String blobId = "a".repeat(Segment.BLOB_ID_SMALL_LIMIT);
        BlobStoreBlob blob = new BlobStoreBlob(null, blobId);
        producer.writeBlob(blob);

        failBeforeSegmentWrite = true;
        IOException failure = assertThrows(IOException.class, producer::flush);
        assertEquals("Simulated failure before segment write", failure.getMessage());
        assertNull(cacheManager.getStringCache(0).get(blobId));
        failBeforeSegmentWrite = false;

        RecordId recovered = consumer.writeBlob(blob);
        consumer.flush();
        assertEquals(blobId, store.getReader().readBlob(recovered).getBlobId());

        store.flush();
        // Copy the active archive before close writes its index and binary references.
        File snapshot = folder.newFolder("unfinished-store");
        File source = new File(folder.getRoot(), "segment-store");
        for (String name : new String[] {"data00000a.tar", "journal.log", "manifest"}) {
            Files.copy(new File(source, name).toPath(), new File(snapshot, name).toPath());
        }
        try (ReadOnlyFileStore reopened = FileStoreBuilder.fileStoreBuilder(snapshot).buildReadOnly()) {
            Set<String> references = new HashSet<>();
            reopened.collectBlobReferences(references::add);
            assertEquals(Set.of(blobId), references);
        }
    }

    private FileStore createFileStore() throws Exception {
        File dir = folder.newFolder("segment-store");
        return FileStoreBuilder.fileStoreBuilder(dir).withCustomPersistence(new TarPersistence(dir) {
            @Override
            public SegmentArchiveManager createArchiveManager(boolean memoryMapping, boolean offHeapAccess,
                                                              IOMonitor ioMonitor, FileStoreMonitor fileStoreMonitor,
                                                              RemoteStoreMonitor remoteStoreMonitor) {
                return new TestArchiveManager(dir, fileStoreMonitor, ioMonitor, memoryMapping, offHeapAccess);
            }
        }).build();
    }

    private class TestArchiveManager extends SegmentTarManager {

        private final File segmentStoreDir;
        private final FileStoreMonitor fileStoreMonitor;
        private final IOMonitor ioMonitor;

        TestArchiveManager(File segmentStoreDir, FileStoreMonitor fileStoreMonitor, IOMonitor ioMonitor,
                           boolean memoryMapping, boolean offHeapAccess) {
            super(segmentStoreDir, fileStoreMonitor, ioMonitor, memoryMapping, offHeapAccess);
            this.segmentStoreDir = segmentStoreDir;
            this.fileStoreMonitor = fileStoreMonitor;
            this.ioMonitor = ioMonitor;
        }

        @Override
        public @NotNull SegmentArchiveWriter create(String archiveName) {
            return new TestArchiveWriter(new File(segmentStoreDir, archiveName), fileStoreMonitor, ioMonitor);
        }
    }

    private class TestArchiveWriter extends SegmentTarWriter {
        TestArchiveWriter(File file, FileStoreMonitor monitor, IOMonitor ioMonitor) {
            super(file, monitor, ioMonitor);
        }

        @Override
        public void writeSegment(long msb, long lsb, byte[] data, int offset, int size,
                                 int generation, int fullGeneration, boolean compacted) throws IOException {
            if (failBeforeSegmentWrite) {
                if (blockAppend) {
                    appendStarted.countDown();
                    try {
                        if (!resumeAppend.await(20, TimeUnit.SECONDS)) {
                            throw new IOException("Timed out waiting to resume append");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
                throw new IOException("Simulated failure before segment write");
            }
            super.writeSegment(msb, lsb, data, offset, size, generation, fullGeneration, compacted);
            ByteBuffer segmentData = ByteBuffer.wrap(data, offset, size);
            segmentId2Size.computeIfAbsent(new UUID(msb, lsb), uuid -> new HashSet<>()).add(size);
            if (store != null) {
                SegmentId id = new SegmentId(store, msb, lsb);
                Segment s = new Segment(store.getSegmentIdProvider(), id, segmentData);
                System.out.println(s);
            }
            if (failAfterSegmentWrite) {
                throw new IOException("Simulated failure after segment write");
            }
        }
    }
}
