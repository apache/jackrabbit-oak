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

import static org.apache.jackrabbit.oak.segment.SegmentCache.DEFAULT_SEGMENT_CACHE_MB;
import static org.apache.jackrabbit.oak.segment.SegmentCache.newSegmentCache;
import static org.apache.jackrabbit.oak.segment.SegmentStore.EMPTY_STORE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import org.apache.jackrabbit.oak.cache.AbstractCacheStats;
import org.apache.jackrabbit.oak.cache.api.Cache;
import org.apache.jackrabbit.oak.cache.api.CacheBuilder;
import org.apache.jackrabbit.oak.cache.api.EvictionCause;
import org.apache.jackrabbit.oak.segment.spi.RepositoryNotReachableException;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

/**
 * {@link SegmentCache} unit tests. L1/L2 behaviour assertions that depend on admission/eviction
 * policy assume the default Oak build (Caffeine-backed {@code oak.cache} segment cache); the Guava
 * cache implementation is not covered here.
 */
public class SegmentCacheTest {

    private boolean incomingOak12214Toggle;

    /** Preserves the incoming state without overriding the production default. */
    @Before
    public void saveOak12214Toggle() {
        incomingOak12214Toggle = SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.get();
    }

    /** Restores the shared toggle so other tests retain their incoming configuration. */
    @After
    public void restoreOak12214Toggle() {
        SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(incomingOak12214Toggle);
    }

    private final SegmentCache cache = newSegmentCache(DEFAULT_SEGMENT_CACHE_MB);

    private final SegmentId id1 = new SegmentId(EMPTY_STORE, 0x0000000000000001L, 0xa000000000000001L, cache::recordHit);
    private final Segment segment1 = mock(Segment.class);
    private final SegmentId id2 = new SegmentId(EMPTY_STORE, 0x0000000000000002L, 0xa000000000000002L, cache::recordHit);
    private final Segment segment2 = mock(Segment.class);
    private final SegmentId id3 = new SegmentId(EMPTY_STORE, 0x0000000000000003L, 0xa000000000000003L, cache::recordHit);
    private final Segment segment3 = mock(Segment.class);

    {
        when(segment1.getSegmentId()).thenReturn(id1);
        when(segment1.estimateMemoryUsage()).thenReturn(1);
        when(segment2.getSegmentId()).thenReturn(id2);
        when(segment2.estimateMemoryUsage()).thenReturn(2);
        when(segment3.getSegmentId()).thenReturn(id3);
        when(segment3.estimateMemoryUsage()).thenReturn(DEFAULT_SEGMENT_CACHE_MB * 1024 * 1024);
    }

    @Test(expected = SegmentNotFoundException.class)
    public void snfeFromUncachedSegment() {
        id1.getSegment();
    }

    @Test
    public void putTest() throws ExecutionException {
        cache.putSegment(segment1);

        // Segment should be memoised with its id
        assertEquals(segment1, id1.getSegment());

        // Segment should be cached with the segmentId and thus not trigger a call
        // to the (empty) node store.
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));
    }

    @Test
    public void getSegmentWrapsCheckedLoaderFailureInExecutionException() {
        Exception failure = new Exception("load failed");

        try {
            cache.getSegment(id1, () -> {
                throw failure;
            });
            fail("expected ExecutionException");
        } catch (ExecutionException e) {
            assertEquals(failure, e.getCause());
            assertEquals("load failed", e.getCause().getMessage());
        }
    }

    @Test
    public void getSegmentWrapsRuntimeLoaderFailureWithOriginalCause() throws ExecutionException {
        RepositoryNotReachableException failure = new RepositoryNotReachableException(null);

        try {
            cache.getSegment(id1, () -> {
                throw failure;
            });
            fail("expected RuntimeException");
        } catch (RuntimeException e) {
            assertSame(failure, e.getCause());
        }
    }

    @Test
    public void invalidateTests() throws ExecutionException {
        cache.putSegment(segment1);
        assertEquals(segment1, id1.getSegment());
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));

        // Clearing the cache should cause an eviction call back for id
        cache.clear();

        // Check eviction cleared memoisation
        awaitUnloaded(id1);

        // Check that segment1 was evicted and needs reloading through the node store
        AtomicBoolean cached = new AtomicBoolean(true);
        assertEquals(segment1, cache.getSegment(id1, () -> {
            cached.set(false);
            return segment1;
        }));
        assertFalse(cached.get());

        // Assert that segment1 was loaded again
        assertEquals(segment1, id1.getSegment());
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));
    }

    @Test
    public void evictionDuringPut() throws ExecutionException {
        cache.putSegment(segment3);

        // Check eviction cleared memoisation
        awaitUnloaded(id3);

        // Check that segment3 was evicted inside put because of its size and needs
        // reloading through the node store
        AtomicBoolean cached = new AtomicBoolean(true);
        assertEquals(segment3, cache.getSegment(id3, () -> {
            cached.set(false);
            return segment3;
        }));
        assertFalse(cached.get());
    }

    @Test
    public void evictionDuringLoad() throws ExecutionException {
        cache.getSegment(id3, () -> segment3);

        // Check eviction cleared memoisation
        awaitUnloaded(id3);

        // Check that segment3 was evicted inside put because of its size and needs
        // reloading through the node store
        AtomicBoolean cached = new AtomicBoolean(true);
        assertEquals(segment3, cache.getSegment(id3, () -> {
            cached.set(false);
            return segment3;
        }));
        assertFalse(cached.get());
    }

    /**
     * A stale removal notification for an evicted segment must not clobber a fresher reload of
     * the same id that raced ahead of it (runs asynchronously, see {@link CacheBuilder}).
     *
     * <p>The notification is delivered directly via reflection instead of waiting for Caffeine's
     * real async dispatch, keeping the test deterministic.
     */
    @Test
    public void staleRemovalNotificationDoesNotClobberFresherReload() throws ReflectiveOperationException {
        cache.putSegment(segment1);
        assertEquals(segment1, id1.getSegment());

        Segment reloadedSegment1 = mock(Segment.class);
        when(reloadedSegment1.getSegmentId()).thenReturn(id1);
        when(reloadedSegment1.estimateMemoryUsage()).thenReturn(1);

        // Reload lands before the stale removal notification for the original segment1 is delivered.
        id1.loaded(reloadedSegment1);
        invokeOnRemove(cache, id1, segment1, EvictionCause.SIZE);

        assertEquals("a stale removal notification must not clobber a fresher reload of the same id",
                reloadedSegment1, id1.getSegment());
    }

    @Test
    public void onlyAutomaticRemovalsCountAsEvictions() throws ReflectiveOperationException {
        AbstractCacheStats stats = cache.getCacheStats();
        invokeOnRemove(cache, id1, segment1, EvictionCause.REPLACED);
        invokeOnRemove(cache, id2, segment2, EvictionCause.EXPLICIT);
        assertEquals(0, stats.getEvictionCount());

        invokeOnRemove(cache, id1, segment1, EvictionCause.SIZE);
        invokeOnRemove(cache, id2, segment2, EvictionCause.EXPIRED);
        invokeOnRemove(cache, id3, segment3, EvictionCause.COLLECTED);
        assertEquals(3, stats.getEvictionCount());
    }

    private static void invokeOnRemove(SegmentCache cache, SegmentId key, Segment value, EvictionCause cause)
            throws ReflectiveOperationException {
        Method onRemove = cache.getClass()
                .getDeclaredMethod("onRemove", SegmentId.class, Segment.class, EvictionCause.class);
        onRemove.setAccessible(true);
        onRemove.invoke(cache, key, value, cause);
    }

    /** Propagation can be toggled without affecting L1 hit accounting. */
    @Test
    public void l1HitsOnlyTouchL2WhenPropagationEnabled() throws ReflectiveOperationException {
        SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(false);
        Cache<SegmentId, Segment> l2Cache = CacheBuilder.<SegmentId, Segment>newBuilder()
                .maximumSize(1)
                .recordStats()
                .build();
        Field cacheField = cache.getClass().getDeclaredField("cache");
        cacheField.setAccessible(true);
        cacheField.set(cache, l2Cache);
        cache.putSegment(segment1);

        assertSame(segment1, id1.getSegment());
        assertEquals(1, cache.getCacheStats().getHitCount());
        assertEquals(0, l2Cache.stats().requestCount());

        SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(true);
        assertSame(segment1, id1.getSegment());
        assertEquals(2, cache.getCacheStats().getHitCount());
        assertEquals(1, l2Cache.stats().hitCount());

        SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(false);
        assertSame(segment1, id1.getSegment());
        assertEquals(3, cache.getCacheStats().getHitCount());
        assertEquals(1, l2Cache.stats().requestCount());
    }

    /** The startup property controls the initial state without preventing runtime changes. */
    @Test
    public void systemPropertyInitialisesPropagationToggle() throws IOException, ReflectiveOperationException {
        String property = "oak.segmentCache.propagateL1HitsToL2";
        String previousValue = System.getProperty(property);
        try {
            System.clearProperty(property);
            assertFalse(loadIsolatedPropagationToggle().get());

            System.setProperty(property, "true");
            AtomicBoolean toggle = loadIsolatedPropagationToggle();
            assertTrue(toggle.get());
            toggle.set(false);
            assertFalse(toggle.get());

            System.setProperty(property, "false");
            toggle = loadIsolatedPropagationToggle();
            assertFalse(toggle.get());
            toggle.set(true);
            assertTrue(toggle.get());
        } finally {
            if (previousValue == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previousValue);
            }
        }
    }

    private static AtomicBoolean loadIsolatedPropagationToggle() throws IOException, ReflectiveOperationException {
        String className = SegmentCache.class.getName();
        URL location = SegmentCache.class.getProtectionDomain().getCodeSource().getLocation();
        try (URLClassLoader loader = new URLClassLoader(new URL[] {location}, SegmentCache.class.getClassLoader()) {
            @Override
            protected synchronized Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (!name.equals(className) && !name.startsWith(className + "$")) {
                    return super.loadClass(name, resolve);
                }
                Class<?> type = findLoadedClass(name);
                if (type == null) {
                    type = findClass(name);
                }
                if (resolve) {
                    resolveClass(type);
                }
                return type;
            }
        }) {
            Class<?> type = Class.forName(className, true, loader);
            return (AtomicBoolean) type.getField("FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED").get(null);
        }
    }

    /**
     * Verifies that repeated L1 hits keep a hot segment in L2 under eviction pressure.
     *
     * <p><strong>Contract asserted:</strong> after filling a 1&nbsp;MB cache and many L1 hits on
     * {@code hotId}, {@link SegmentCache#getSegment(SegmentId, Callable)} must still return the
     * memoised segment without calling the loader (no {@link SegmentNotFoundException} on L1).
     *
     * <p><strong>Implementation note:</strong> Oak's default segment cache uses Caffeine; this
     * workload relies on feeding L2 on each L1 hit so the hot entry is not chosen for eviction
     * when a sixteenth entry is added. Caffeine's internal SLRU/TinyLFU details may change across
     * versions; if this test becomes unstable, prefer tightening the scenario or asserting via
     * {@link AbstractCacheStats} rather than internal queue names.
     */
    @Test
    public void recordAccessKeepsHotSegmentInL2UnderPressure() throws ExecutionException {
        SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(true);
        // 1 MB cache; 15 × 64 KB = 983 KB fits, 16th entry forces an eviction.
        SegmentCache smallCache = newSegmentCache(1);
        SegmentId hotId = new SegmentId(EMPTY_STORE, 0xdeadL, 0xa000000000000001L, smallCache::recordHit);
        Segment hotSeg = mock(Segment.class);
        when(hotSeg.getSegmentId()).thenReturn(hotId);
        when(hotSeg.estimateMemoryUsage()).thenReturn(64 * 1024);

        // Load hotId first — it becomes the probationary LRU (oldest, eviction candidate).
        smallCache.getSegment(hotId, () -> hotSeg);

        // Fill the rest of the cache with 14 fillers (no re-accesses), all in probationary.
        for (int i = 0; i < 14; i++) {
            SegmentId filler = new SegmentId(EMPTY_STORE, i + 10L, 0xa000000000000010L + i);
            Segment fillerSeg = mock(Segment.class);
            when(fillerSeg.getSegmentId()).thenReturn(filler);
            when(fillerSeg.estimateMemoryUsage()).thenReturn(64 * 1024);
            smallCache.getSegment(filler, () -> fillerSeg);
        }

        long hitCountBeforeL1 = smallCache.getCacheStats().getHitCount();
        // 20 L1 hits after the cache is full: each calls recordHit (and getIfPresent when toggle on).
        for (int i = 0; i < 20; i++) {
            assertEquals(hotSeg, hotId.getSegment());
        }
        assertEquals("each L1 hit should increment segment cache hit stats", 20,
                smallCache.getCacheStats().getHitCount() - hitCountBeforeL1);

        // Add a 16th entry to force eviction pressure; hotId must still be served from cache + L1.
        SegmentId trigger = new SegmentId(EMPTY_STORE, 999L, 0xa000000000000999L);
        Segment triggerSeg = mock(Segment.class);
        when(triggerSeg.getSegmentId()).thenReturn(trigger);
        when(triggerSeg.estimateMemoryUsage()).thenReturn(64 * 1024);
        smallCache.getSegment(trigger, () -> triggerSeg);

        // hotId must still be in L2 — loader must not be called.
        assertEquals(hotSeg, smallCache.getSegment(hotId, () -> failToLoad(hotId)));
        // L1 memoisation must also be intact.
        assertEquals(hotSeg, hotId.getSegment());
    }

    /**
     * With {@link SegmentCache#FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED} disabled, L1 hits do not touch L2, so repeated
     * L1 reads do not refresh eviction policy for {@code hotId}. Under churn (each iteration loads a
     * new 64&nbsp;KB segment while the cache stays at capacity), {@code hotId} is eventually evicted
     * from L2 and must be reloaded via the loader.
     *
     * <p>The {@code finally} block restores the toggle so other tests are unaffected.
     */
    @Test
    @Ignore
    public void hotSegmentEvictedWithoutL2Notification() throws ExecutionException {
        boolean incomingToggle = SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.getAndSet(false);
        try {
            // 1 MB cache — same size as the positive test.
            SegmentCache smallCache = newSegmentCache(1);
            SegmentId hotId = new SegmentId(EMPTY_STORE, 0xdeadL, 0xa000000000000001L, smallCache::recordHit);
            Segment hotSeg = mock(Segment.class);
            when(hotSeg.getSegmentId()).thenReturn(hotId);
            when(hotSeg.estimateMemoryUsage()).thenReturn(64 * 1024);

            smallCache.getSegment(hotId, () -> hotSeg);

            for (int i = 0; i < 14; i++) {
                SegmentId filler = new SegmentId(EMPTY_STORE, i + 10L, 0xa000000000000010L + i);
                Segment fillerSeg = mock(Segment.class);
                when(fillerSeg.getSegmentId()).thenReturn(filler);
                when(fillerSeg.estimateMemoryUsage()).thenReturn(64 * 1024);
                smallCache.getSegment(filler, () -> fillerSeg);
            }

            for (int i = 0; i < 20; i++) {
                assertEquals(hotSeg, hotId.getSegment());
            }

            // hotId's L2 admission frequency is frozen at 1 (its initial load is the only L2 touch it
            // ever gets, since L1 hits don't propagate here). Caffeine's W-TinyLFU only evicts hotId
            // in favour of a new candidate once the candidate's frequency exceeds hotId's (see
            // BoundedLocalCache#admit) - a same-frequency candidate loses ties and is discarded
            // instead, which is exactly what a single-touch probe is. Relying on the adaptive
            // hill-climbing to widen the window eventually is what made this flaky: it can need far
            // more churn than fits in the timeout under a loaded CI host. Touch each probe twice via
            // the L2 API directly (bypassing L1 memoisation) so its frequency reliably beats hotId's,
            // guaranteeing admission/eviction deterministically instead of statistically.
            AtomicBoolean reloaded = new AtomicBoolean(false);
            AtomicInteger round = new AtomicInteger(0);
            await(() -> {
                int i = round.getAndIncrement();
                SegmentId probe = new SegmentId(EMPTY_STORE, 4000L + i, 0xa0000000000e0000L + i);
                Segment probeSeg = mock(Segment.class);
                when(probeSeg.getSegmentId()).thenReturn(probe);
                when(probeSeg.estimateMemoryUsage()).thenReturn(64 * 1024);
                try {
                    smallCache.getSegment(probe, () -> probeSeg);
                    smallCache.getSegment(probe, () -> probeSeg);
                    smallCache.getSegment(hotId, () -> {
                        reloaded.set(true);
                        return hotSeg;
                    });
                } catch (ExecutionException e) {
                    throw new AssertionError(e);
                }
                return reloaded.get();
            }, "hotId should have been evicted from L2 when notification is disabled");
        } finally {
            SegmentCache.FT_OAK_12214_PROPAGATE_L1_HITS_TO_L2_ENABLED.set(incomingToggle);
        }
    }

    @Test
    public void nonEmptyCacheStatsTest() throws Exception {
        AbstractCacheStats stats = cache.getCacheStats();

        // empty cache
        assertEquals(0, stats.getElementCount());
        assertEquals(0, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(0, stats.getMissCount());
        assertEquals(0, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        // load
        cache.getSegment(id1, () -> segment1);
        assertEquals(1, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(33, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(1, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        // cache hit
        assertEquals(segment1, id1.getSegment());
        assertEquals(1, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(33, stats.estimateCurrentWeight());
        assertEquals(1, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(2, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        cache.clear();
        awaitEviction(stats, 0); // explicit removals are not evictions
        assertEquals(0, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(1, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(2, stats.getRequestCount());

        stats.resetStats();
        assertEquals(0, stats.getElementCount());
        assertEquals(0, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(0, stats.getMissCount());
        assertEquals(0, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        // Eviction during put
        cache.getSegment(id3, () -> segment3);
        awaitEviction(stats, 1);
        assertEquals(0, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(1, stats.getRequestCount());
    }

    @Test
    public void emptyCacheStatsTest() throws Exception {
        SegmentCache cache = newSegmentCache(0);
        AbstractCacheStats stats = cache.getCacheStats();

        // empty cache
        assertEquals(0, stats.getElementCount());
        assertEquals(0, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(0, stats.getMissCount());
        assertEquals(0, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        // load
        cache.getSegment(id1, () -> segment1);
        assertEquals(0, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(1, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        // No cache hit
        try {
            id1.getSegment();
            fail(id1 + " should not be in the cache");
        } catch (SegmentNotFoundException expected) {}

        cache.clear();
        assertEquals(0, stats.getElementCount());
        assertEquals(1, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(1, stats.getMissCount());
        assertEquals(1, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());

        stats.resetStats();
        assertEquals(0, stats.getElementCount());
        assertEquals(0, stats.getLoadCount());
        assertEquals(0, stats.estimateCurrentWeight());
        assertEquals(0, stats.getHitCount());
        assertEquals(0, stats.getMissCount());
        assertEquals(0, stats.getRequestCount());
        assertEquals(0, stats.getEvictionCount());
    }

    /**
     * Preserves concurrent hit counts for both cache implementations and after stats reset.
     */
    @Test
    public void concurrentHitCountsAreNotLost() throws Exception {
        cache.putSegment(segment1);
        SegmentCache emptyCache = newSegmentCache(0);
        int hitsPerWorker = 100_000;
        ExecutorService workers = Executors.newFixedThreadPool(4);
        try (AutoCloseable cleanup = () -> {
            workers.shutdownNow();
            assertTrue("Hit-count workers did not terminate", workers.awaitTermination(10, TimeUnit.SECONDS));
        }) {
            List<Future<Void>> results = new ArrayList<>();
            for (int worker = 0; worker < 4; worker++) {
                results.add(workers.submit(() -> {
                    for (int hit = 0; hit < hitsPerWorker && !Thread.currentThread().isInterrupted(); hit++) {
                        id1.getSegment();
                        emptyCache.recordHit(id1);
                    }
                    return null;
                }));
            }
            for (Future<Void> result : results) {
                result.get(30, TimeUnit.SECONDS);
            }
            assertEquals(4L * hitsPerWorker, cache.getCacheStats().getHitCount());
            assertEquals(4L * hitsPerWorker, emptyCache.getCacheStats().getHitCount());
            cache.getCacheStats().resetStats();
            emptyCache.getCacheStats().resetStats();
            assertEquals(0, cache.getCacheStats().getHitCount());
            assertEquals(0, emptyCache.getCacheStats().getHitCount());
            id1.getSegment();
            emptyCache.recordHit(id1);
            assertEquals(1, cache.getCacheStats().getHitCount());
            assertEquals(1, emptyCache.getCacheStats().getHitCount());
        }
    }

    /** Waits until {@code id} is no longer memoised in L1 (eviction runs asynchronously). */
    private static void awaitUnloaded(SegmentId id) {
        await(() -> {
            try {
                id.getSegment();
                return false;
            } catch (SegmentNotFoundException e) {
                return true;
            }
        }, id + " should have been unloaded");
    }

    /**
     * Waits until the asynchronous eviction callback has fully run: the eviction count reaches
     * {@code expectedEvictions} and the weight it releases has been subtracted.
     */
    private static void awaitEviction(AbstractCacheStats stats, long expectedEvictions) {
        await(() -> stats.getEvictionCount() == expectedEvictions && stats.estimateCurrentWeight() == 0,
                "expected " + expectedEvictions + " evictions and zero weight, got "
                        + stats.getEvictionCount() + " evictions and weight " + stats.estimateCurrentWeight());
    }

    private static void await(BooleanSupplier condition, String message) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            // Thread.yield() can be a no-op and busy-spin here; parkNanos() reliably yields.
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        fail(message);
    }

    private static Segment failToLoad(SegmentId id) {
        fail("Cache should not need to load " + id);
        return null;
    }

}
