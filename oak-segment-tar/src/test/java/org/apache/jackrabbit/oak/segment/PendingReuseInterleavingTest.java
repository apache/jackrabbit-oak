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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.ref.Reference;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.jackrabbit.oak.cache.api.CacheStatsSnapshot;
import org.apache.jackrabbit.oak.plugins.blob.BlobStoreBlob;
import org.apache.jackrabbit.oak.segment.memory.MemoryStore;
import org.apache.jackrabbit.oak.segment.spi.persistence.GCGeneration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Interleavings around pending deduplication entries: a pending record must not be reused once
 * its buffer can be appended after the consumer, and retired or reset state must not resurface.
 */
class PendingReuseInterleavingTest {

    private final ExecutorService executor = Executors.newFixedThreadPool(2);

    @AfterEach
    void tearDown() throws InterruptedException {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, SECONDS));
    }

    @Test
    void globalPoolFlushAfterEligibilityCheckKeepsAppendOrder() throws Exception {
        MemoryStore memory = new MemoryStore();
        BlockingStore store = new BlockingStore(memory);
        GCGeneration generation = GCGeneration.NULL;
        SegmentBufferWriterPool pool = SegmentBufferWriterPool.factory(
                memory.getSegmentIdProvider(), "race", () -> generation)
                .newPool(SegmentBufferWriterPool.PoolType.GLOBAL);
        CountDownLatch eligibilityChecked = new CountDownLatch(1);
        AtomicBoolean pauseNextCheck = new AtomicBoolean();
        WriteOperationHandler handler = new WriteOperationHandler() {
            @Override
            public GCGeneration getGCGeneration() {
                return generation;
            }

            @Override
            public RecordId execute(GCGeneration gcGeneration, WriteOperation operation) throws IOException {
                return pool.execute(gcGeneration, operation);
            }

            @Override
            public boolean canReferenceInFlightSegment(SegmentId id, GCGeneration gcGeneration) {
                boolean eligible = pool.canReferenceInFlightSegment(id, gcGeneration);
                if (pauseNextCheck.compareAndSet(true, false)) {
                    // Let a flush start appending the source buffer before the cached ID is consumed.
                    eligibilityChecked.countDown();
                    await(store.appendStarted);
                    // The global pool blocks writes until the flush has appended its batch.
                    store.resumeAppend.countDown();
                }
                return eligible;
            }

            @Override
            public void flush(SegmentStore target) throws IOException {
                pool.flush(target);
            }
        };
        DefaultSegmentWriter writer = new DefaultSegmentWriter(store, memory.getReader(),
                memory.getSegmentIdProvider(), null, new WriterCacheManager.Default(), handler, 0);
        String blobId = "a".repeat(Segment.BLOB_ID_SMALL_LIMIT);
        RecordId source = writer.writeString(blobId);
        store.blocked = source.getSegmentId();
        pauseNextCheck.set(true);
        var flush = executor.submit(() -> {
            await(eligibilityChecked);
            writer.flush();
            return null;
        });
        RecordId dependent;
        try {
            dependent = writer.writeBlob(new BlobStoreBlob(null, blobId));
            // Roll over the replacement buffer after the flush.
            for (int i = 0; i < 32; i++) {
                writer.writeString(i + "b".repeat(12_000));
            }
        } finally {
            store.resumeAppend.countDown();
        }
        flush.get(10, SECONDS);
        writer.flush();

        assertEquals(blobId, memory.getReader().readBlob(dependent).getBlobId());
        Set<UUID> appended = new HashSet<>();
        for (SegmentId id : store.accepted) {
            Segment segment = memory.readSegment(id);
            for (int i = 0; i < segment.getReferencedSegmentIdCount(); i++) {
                UUID referenced = segment.getReferencedSegmentId(i);
                assertTrue(appended.contains(referenced), id + " appended before " + referenced);
            }
            appended.add(id.asUUID());
        }
    }

    @Test
    void wrapperCreatedDuringPurgeDoesNotReturnRetiredEntries() throws Exception {
        PendingSegmentTracker tracker = new PendingSegmentTracker();
        Cache<String, RecordId> old = RecordCache.<String>factory(100).get();
        old.put("retired", RecordId.NULL);
        AtomicReference<Cache<String, RecordId>> published = new AtomicReference<>(old);
        CountDownLatch retired = new CountDownLatch(1);
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch evicted = new CountDownLatch(1);
        var eviction = executor.submit(() -> {
            try {
                tracker.evict(generation -> generation == 0, () -> {
                    retired.countDown();
                    await(captured);
                    published.set(RecordCache.<String>factory(100).get());
                });
            } finally {
                evicted.countDown();
            }
        });
        await(retired);
        var construction = executor.submit(() -> tracker.stagingCache(0, () -> {
            // Capture the old cache during the purge and resume after the eviction completed.
            Cache<String, RecordId> cache = published.get();
            captured.countDown();
            await(evicted);
            return cache;
        }, PendingSegmentTracker.Kind.STRING, id -> false));
        Cache<String, RecordId> wrapper = construction.get(10, SECONDS);
        eviction.get(10, SECONDS);

        assertNull(wrapper.get("retired"));
        Cache<String, RecordId> fresh = tracker.stagingCache(0, published::get,
                PendingSegmentTracker.Kind.STRING, id -> false);
        fresh.put("fresh", RecordId.NULL);
        assertEquals(RecordId.NULL, fresh.get("fresh"));
    }

    @Test
    void ownershipIsCheckedOnlyForStagedKeys() {
        PendingSegmentTracker tracker = new PendingSegmentTracker();
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        AtomicInteger checks = new AtomicInteger();
        AtomicBoolean eligible = new AtomicBoolean();
        MapCache published = new MapCache();
        Cache<String, RecordId> cache = tracker.stagingCache(0, () -> published,
                PendingSegmentTracker.Kind.STRING, id -> {
                    checks.incrementAndGet();
                    return eligible.get();
                });
        cache.put("staged", recordId);

        assertNull(cache.get("missing"));
        assertEquals(0, checks.get());
        assertNull(cache.get("staged"));
        assertEquals(1, checks.get());
        eligible.set(true);
        assertEquals(recordId, cache.get("staged"));
        assertEquals(2, checks.get());
        tracker.segmentWritten(writes);
        assertEquals(recordId, cache.get("staged"));
        assertEquals(2, checks.get());
        Reference.reachabilityFence(writes);
    }

    @Test
    void statsResetDuringPendingHitsReportsNoPhantomMisses() throws Exception {
        WriterCacheManager.Default manager = new WriterCacheManager.Default();
        @SuppressWarnings("unchecked")
        var records = (RecordCache<String>) manager.getStringCache(0);
        PendingSegmentTracker tracker = manager.pendingSegments();
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        Cache<String, RecordId> staged = manager.getStringCache(0, id -> id == recordId.getSegmentId());
        staged.put("staged", recordId);
        assertNull(records.get("actually-missing"));
        var mbean = manager.getStringCacheStats();

        var backingField = records.getClass().getDeclaredField("cache");
        backingField.setAccessible(true);
        @SuppressWarnings("unchecked")
        var backing = (org.apache.jackrabbit.oak.cache.api.Cache<String, RecordId>) backingField.get(records);
        var paused = Mockito.spy(backing);
        CountDownLatch snapshotTaken = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean pauseFirst = new AtomicBoolean(true);
        Mockito.doAnswer(invocation -> {
            CacheStatsSnapshot snapshot = backing.stats();
            if (pauseFirst.compareAndSet(true, false)) {
                snapshotTaken.countDown();
                await(release);
            }
            return snapshot;
        }).when(paused).stats();
        backingField.set(records, paused);
        try {
            var reset = executor.submit(mbean::resetStats);
            await(snapshotTaken);
            // Pending hits complete while the reset holds an older backing snapshot.
            assertEquals(recordId, staged.get("staged"));
            assertEquals(recordId, staged.get("staged"));
            release.countDown();
            reset.get(10, SECONDS);
            assertEquals(0, mbean.getMissCount());
        } finally {
            release.countDown();
            backingField.set(records, backing);
            Reference.reachabilityFence(writes);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, SECONDS), "Timed out waiting for the scheduled interleaving");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static final class BlockingStore implements SegmentStore {
        private final MemoryStore delegate;
        private final CountDownLatch appendStarted = new CountDownLatch(1);
        private final CountDownLatch resumeAppend = new CountDownLatch(1);
        private final List<SegmentId> accepted = new CopyOnWriteArrayList<>();
        private volatile SegmentId blocked;

        private BlockingStore(MemoryStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean containsSegment(SegmentId id) {
            return delegate.containsSegment(id);
        }

        @Override
        public Segment readSegment(SegmentId id) {
            return delegate.readSegment(id);
        }

        @Override
        public void writeSegment(SegmentId id, byte[] data, int offset, int length) throws IOException {
            if (id.equals(blocked)) {
                appendStarted.countDown();
                await(resumeAppend);
            }
            delegate.writeSegment(id, data, offset, length);
            accepted.add(id);
        }
    }

    private static final class MapCache implements Cache<String, RecordId> {
        private final Map<String, RecordId> values = new HashMap<>();

        @Override
        public void put(String key, RecordId value) {
            values.put(key, value);
        }

        @Override
        public void put(String key, RecordId value, byte cost) {
            values.put(key, value);
        }

        @Override
        public RecordId get(String key) {
            return values.get(key);
        }

        @Override
        public int capacity() {
            return 16384;
        }

        @Override
        public int weigh(String key, RecordId value) {
            return 1;
        }
    }
}
