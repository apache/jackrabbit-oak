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

package org.apache.jackrabbit.oak.segment;

import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;

import java.io.IOException;
import java.lang.ref.Reference;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.jackrabbit.oak.commons.concurrent.ExecutorCloser;
import org.apache.jackrabbit.oak.segment.WriterCacheManager.Default;
import org.apache.jackrabbit.oak.segment.WriterCacheManager.Empty;
import org.apache.jackrabbit.oak.segment.file.PriorityCache;
import org.apache.jackrabbit.oak.stats.DefaultStatisticsProvider;
import org.apache.jackrabbit.oak.stats.MeterStats;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.apache.jackrabbit.oak.stats.StatsOptions;
import org.awaitility.Awaitility;
import org.junit.Test;

public class WriteCacheManagerTest {

    @Test
    public void emptyGenerations() {
        WriterCacheManager cache = Empty.INSTANCE;
        assertEquals(
                cache.getTemplateCache(0),
                cache.getTemplateCache(1));
        assertEquals(
                cache.getStringCache(0),
                cache.getStringCache(1));
    }

    @Test
    public void nonEmptyGenerations() {
        WriterCacheManager cache = new Default();
        assertNotEquals(
                cache.getTemplateCache(0),
                cache.getTemplateCache(1));
        assertNotEquals(
                cache.getStringCache(0),
                cache.getStringCache(1));
    }

    @Test
    public void accessTrackingCacheForwardsToDelegate() {
        WriterCacheManager tracked = new Default().withAccessTracking("test", StatisticsProvider.NOOP);

        tracked.getStringCache(0).put("key", RecordId.NULL);
        assertEquals(RecordId.NULL, tracked.getStringCache(0).get("key"));

        tracked.getNodeCache(0).put("stableId", RecordId.NULL, (byte) 1);
        assertEquals(RecordId.NULL, tracked.getNodeCache(0).get("stableId"));
    }

    @Test
    public void accessTrackingCacheNeverGoesStaleAfterDelegateEviction() {
        Default delegate = new Default();
        WriterCacheManager tracked = delegate.withAccessTracking("test", StatisticsProvider.NOOP);

        tracked.getStringCache(0).put("key", RecordId.NULL);
        tracked.getNodeCache(0).put("stableId", RecordId.NULL, (byte) 1);

        // Simulate a GC monitor evicting a (failed) generation before it is retried
        // with the same generation number, as done by FileStoreBuilder's
        // EvictingWriteCacheManager#evictGeneration.
        delegate.evictCaches(generation -> generation == 0);

        // getStringCache/getTemplateCache/getNodeCache never cache the wrapped delegate
        // cache: every access resolves it afresh, so the entries written before the
        // eviction above must not resurface once the delegate has discarded them (or,
        // for the node cache, purged them in place).
        assertNull(tracked.getStringCache(0).get("key"));
        assertNull(tracked.getNodeCache(0).get("stableId"));
    }

    @Test
    public void accessTrackingCountsRejectedPendingHitAsMiss() {
        ScheduledExecutorService scheduler = newScheduledThreadPool(1);
        try (ExecutorCloser closer = new ExecutorCloser(scheduler)) {
            StatisticsProvider statistics = new DefaultStatisticsProvider(scheduler);
            WriterCacheManager manager = new Default();
            WriterCacheManager tracked = manager.withAccessTracking("test", statistics);
            Cache<String, RecordId> cache = tracked.getStringCache(0, id -> false);
            RecordId recordId = RecordId.NULL;
            PendingSegmentTracker tracker = manager.pendingSegments();
            PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
            cache.put("key", recordId);
            assertNull(cache.get("key"));

            tracker.segmentWritten(writes);
            assertEquals(recordId, cache.get("key"));
            assertEquals(2, statistics.getMeter(
                    "oak.segment.string-deduplication-cache-test.access-count", StatsOptions.DEFAULT).getCount());
            assertEquals(1, statistics.getMeter(
                    "oak.segment.string-deduplication-cache-test.miss-count", StatsOptions.DEFAULT).getCount());
        }
    }

    @Test
    public void lateInsertCanPublishAfterAppend() {
        Default manager = new Default();
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker tracker = manager.pendingSegments();
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        Cache<String, RecordId> cache = manager.getStringCache(0, id -> false);
        tracker.segmentWritten(writes);
        cache.put("key", recordId);
        assertEquals(recordId, manager.getStringCache(0).get("key"));
    }

    @Test
    public void publishingAnOlderBufferKeepsTheRecentPendingHit() {
        Default manager = new Default();
        PendingSegmentTracker tracker = manager.pendingSegments();
        SegmentId recentId = new SegmentId(SegmentStore.EMPTY_STORE, 1, 0xa000000000000001L);
        RecordId pendingId = new RecordId(recentId, 0);
        PendingSegmentTracker.SegmentWrites older = tracker.segmentOpened(SegmentId.NULL, 0);
        PendingSegmentTracker.SegmentWrites recent = tracker.segmentOpened(recentId, 0);
        Cache<String, RecordId> cache = manager.getStringCache(0, id -> id == recentId);
        cache.put("pending", pendingId);

        tracker.segmentWritten(older);
        assertEquals(pendingId, cache.get("pending"));
        tracker.segmentWritten(recent);
        assertEquals(pendingId, manager.getStringCache(0).get("pending"));
    }

    @Test
    public void evictionDiscardsStagedEntries() {
        Default manager = new Default();
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker tracker = manager.pendingSegments();
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        Cache<String, RecordId> cache = manager.getNodeCache(0, id -> true);
        cache.put("staged", recordId, (byte) 1);
        assertEquals(recordId, cache.get("staged"));

        manager.evictCaches(generation -> generation == 0);
        assertNull(cache.get("staged"));
        Cache<String, RecordId> reusedGeneration = manager.getNodeCache(0, id -> true);
        reusedGeneration.put("evicted-buffer", recordId, (byte) 1);
        tracker.segmentWritten(writes);
        cache.put("late", recordId, (byte) 1);
        assertNull(reusedGeneration.get("staged"));
        assertNull(reusedGeneration.get("evicted-buffer"));
        assertNull(reusedGeneration.get("late"));
        reusedGeneration.put("fresh", recordId, (byte) 1);
        assertEquals(recordId, reusedGeneration.get("fresh"));
    }

    @Test
    public void purgeRunsUnlockedWithoutRevivingTheEvictedGeneration() {
        Default manager = new Default();
        PendingSegmentTracker tracker = manager.pendingSegments();
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        manager.getStringCache(0, id -> true).put("staged", recordId);
        manager.getStringCache(0).put("published", recordId);
        ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            tracker.evict(generation -> generation == 0, () -> {
                try {
                    // Would time out if the purge held the tracker lock.
                    other.submit(() -> tracker.segmentWritten(writes)).get(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                Cache<String, RecordId> during = manager.getStringCache(0, id -> true);
                assertNull(during.get("published"));
                during.put("during", recordId);
            });
        } finally {
            other.shutdownNow();
        }
        assertNull(manager.getStringCache(0).get("staged"));
        assertNull(manager.getStringCache(0).get("during"));
        Cache<String, RecordId> after = manager.getStringCache(0, id -> true);
        after.put("fresh", recordId);
        assertEquals(recordId, after.get("fresh"));
    }

    @Test
    public void stagingBudgetIsSharedAndReleasedByAbandonedBuffers() {
        assertEquals(8, PendingSegmentTracker.stagingBudget(1));
        assertEquals(25, PendingSegmentTracker.stagingBudget(100));
        assertEquals(3750, PendingSegmentTracker.stagingBudget(15000));
        assertEquals(4096, PendingSegmentTracker.stagingBudget(Integer.MAX_VALUE));
        Default manager = new Default(RecordCache.factory(1), RecordCache.factory(1), PriorityCache.factory(1));
        PendingSegmentTracker tracker = manager.pendingSegments();
        Cache<String, RecordId> cache = manager.getStringCache(0, id -> true);
        SegmentId firstId = new SegmentId(SegmentStore.EMPTY_STORE, 1, 0xa000000000000001L);
        SegmentId secondId = new SegmentId(SegmentStore.EMPTY_STORE, 2, 0xa000000000000002L);
        SegmentId thirdId = new SegmentId(SegmentStore.EMPTY_STORE, 3, 0xa000000000000003L);

        stageAndAbandonBuffer(manager, cache, firstId, secondId);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            System.gc();
            assertEquals(0, tracker.staged(PendingSegmentTracker.Kind.STRING));
        });
        assertNull(manager.getStringCache(0).get("first0"));
        PendingSegmentTracker.SegmentWrites third = tracker.segmentOpened(thirdId, 0);
        cache.put("third", new RecordId(thirdId, 0));
        tracker.segmentWritten(third);
        assertEquals(new RecordId(thirdId, 0), manager.getStringCache(0).get("third"));
    }

    private static void stageAndAbandonBuffer(Default manager, Cache<String, RecordId> cache,
            SegmentId firstId, SegmentId secondId) {
        PendingSegmentTracker tracker = manager.pendingSegments();
        PendingSegmentTracker.SegmentWrites first = tracker.segmentOpened(firstId, 0);
        for (int i = 0; i < 8; i++) {
            cache.put("first" + i, new RecordId(firstId, i));
        }
        PendingSegmentTracker.SegmentWrites second = tracker.segmentOpened(secondId, 0);
        cache.put("second", new RecordId(secondId, 0));
        assertEquals(8, tracker.staged(PendingSegmentTracker.Kind.STRING));
        tracker.segmentWritten(second);
        assertNull(manager.getStringCache(0).get("second"));
        // Keep the first buffer alive until this method returns without publishing it.
        Reference.reachabilityFence(first);
    }

    @Test
    public void firstAcceptedWriteWins() {
        Default manager = new Default(RecordCache.factory(100), RecordCache.factory(100), PriorityCache.factory(64));
        PendingSegmentTracker tracker = manager.pendingSegments();
        SegmentId firstId = new SegmentId(SegmentStore.EMPTY_STORE, 1, 0xa000000000000001L);
        SegmentId secondId = new SegmentId(SegmentStore.EMPTY_STORE, 2, 0xa000000000000002L);
        PendingSegmentTracker.SegmentWrites first = tracker.segmentOpened(firstId, 0);
        manager.getStringCache(0, id -> true).put("shared", new RecordId(firstId, 0));
        PendingSegmentTracker.SegmentWrites second = tracker.segmentOpened(secondId, 0);
        manager.getStringCache(0, id -> true).put("shared", new RecordId(secondId, 0));
        SegmentId thirdId = new SegmentId(SegmentStore.EMPTY_STORE, 3, 0xa000000000000003L);
        PendingSegmentTracker.SegmentWrites third = tracker.segmentOpened(thirdId, 1);
        RecordId nextGeneration = new RecordId(thirdId, 0);
        manager.getStringCache(1, id -> true).put("shared", nextGeneration);
        assertEquals(3, tracker.staged(PendingSegmentTracker.Kind.STRING));

        tracker.segmentWritten(first);
        assertEquals(1, tracker.staged(PendingSegmentTracker.Kind.STRING));
        tracker.segmentWritten(second);
        assertEquals(new RecordId(firstId, 0), manager.getStringCache(0).get("shared"));
        tracker.segmentWritten(third);
        assertEquals(0, tracker.staged(PendingSegmentTracker.Kind.STRING));
        assertEquals(nextGeneration, manager.getStringCache(1).get("shared"));
    }

    @Test
    public void stagingStopsAtTheWeightBudget() {
        RecordId original = RecordId.NULL;
        RecordId oversized = new RecordId(original.getSegmentId(), 4);
        Default manager = new Default(RecordCache.factory(100, (key, value) -> (value.equals(oversized) ? 5 : 3) << 20),
                RecordCache.factory(100), PriorityCache.factory(64));
        PendingSegmentTracker tracker = manager.pendingSegments();
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(original.getSegmentId(), 0);
        Cache<String, RecordId> cache = manager.getStringCache(0, id -> true);
        cache.put("heavy", original);
        cache.put("heavy", oversized);
        cache.put("overflow", original);
        assertEquals(1, tracker.staged(PendingSegmentTracker.Kind.STRING));
        assertEquals(3 << 20, manager.getStringCacheStats().estimateCurrentWeight());
        tracker.segmentWritten(writes);
        assertEquals(original, manager.getStringCache(0).get("heavy"));
    }

    @Test
    public void stagingStopsAtTheBudget() {
        // Budgets of 8 entries; the published caches keep everything staged.
        Default manager = new Default(RecordCache.factory(32), RecordCache.factory(32), PriorityCache.factory(32));
        PendingSegmentTracker tracker = manager.pendingSegments();
        RecordId first = RecordId.NULL;
        RecordId replacement = new RecordId(first.getSegmentId(), 4);
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(first.getSegmentId(), 0);
        Cache<String, RecordId> stringCache = manager.getStringCache(0, id -> true);
        Cache<String, RecordId> nodeCache = manager.getNodeCache(0, id -> true);
        for (int i = 0; i < 7; i++) {
            stringCache.put("filler" + i, first);
            nodeCache.put("filler" + i, first, (byte) 1);
        }
        stringCache.put("first", first);
        stringCache.put("first", replacement);
        stringCache.put("overflow", first);
        nodeCache.put("node", first, (byte) 1);
        nodeCache.put("overflow", first, (byte) 1);
        assertEquals(replacement, stringCache.get("first"));
        assertNull(stringCache.get("overflow"));
        assertEquals(first, nodeCache.get("node"));
        assertNull(nodeCache.get("overflow"));
        // Staged entries and their hits count towards the deduplication cache stats.
        assertEquals(8, manager.getStringCacheStats().getElementCount());
        assertEquals(1, manager.getStringCacheStats().getHitCount());
        assertEquals(1, manager.getStringCacheStats().getMissCount());
        assertEquals(1, manager.getNodeCacheStats().getHitCount());
        assertEquals(1, manager.getNodeCacheStats().getMissCount());

        tracker.segmentWritten(writes);
        assertEquals(replacement, manager.getStringCache(0).get("first"));
        assertNull(manager.getStringCache(0).get("overflow"));
        assertEquals(first, manager.getNodeCache(0).get("node"));
        assertNull(manager.getNodeCache(0).get("overflow"));
    }

    @Test
    public void disabledRecordCacheDoesNotStageEntries() {
        Default manager = new Default(RecordCache.factory(0), RecordCache.factory(0), PriorityCache.factory(1));
        RecordId recordId = RecordId.NULL;
        PendingSegmentTracker tracker = manager.pendingSegments();
        PendingSegmentTracker.SegmentWrites writes = tracker.segmentOpened(recordId.getSegmentId(), 0);
        Cache<String, RecordId> cache = manager.getStringCache(0, id -> true);
        cache.put("key", recordId);
        assertNull(cache.get("key"));
        tracker.segmentWritten(writes);
        assertNull(cache.get("key"));
    }

    @Test
    public void accessTrackingCacheSharesStatisticsAcrossCalls() throws IOException {
        ScheduledExecutorService scheduler = newScheduledThreadPool(1);
        try {
            StatisticsProvider statistics = new DefaultStatisticsProvider(scheduler);
            WriterCacheManager tracked = new Default().withAccessTracking("test", statistics);

            // Each getStringCache() call returns a distinct, disposable instance: the
            // access/miss counts must accumulate across them rather than being scoped
            // to a single instance (which is what registering the counters once, in
            // AccessTrackingCacheManager's constructor, achieves).
            tracked.getStringCache(0).get("miss");
            tracked.getStringCache(0).put("key", RecordId.NULL);
            tracked.getStringCache(0).get("key");

            MeterStats accessCount = statistics.getMeter(
                    "oak.segment.string-deduplication-cache-test.access-count", StatsOptions.DEFAULT);
            MeterStats missCount = statistics.getMeter(
                    "oak.segment.string-deduplication-cache-test.miss-count", StatsOptions.DEFAULT);

            assertEquals(2, accessCount.getCount());
            assertEquals(1, missCount.getCount());
        } finally {
            new ExecutorCloser(scheduler).close();
        }
    }

}
