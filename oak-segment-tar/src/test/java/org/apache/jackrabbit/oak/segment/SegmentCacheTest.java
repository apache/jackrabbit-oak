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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import org.apache.jackrabbit.oak.segment.spi.SegmentReadInterruptedException;
import org.apache.jackrabbit.oak.cache.AbstractCacheStats;
import org.apache.jackrabbit.oak.cache.api.EvictionCause;
import org.apache.jackrabbit.oak.segment.spi.RepositoryNotReachableException;
import org.junit.After;
import org.junit.Test;

/**
 * {@link SegmentCache} unit tests. L1/L2 behaviour assertions that depend on admission/eviction
 * policy assume the default Oak build (Caffeine-backed {@code oak.cache} segment cache); the Guava
 * cache implementation is not covered here.
 */
public class SegmentCacheTest {

    private final SegmentCache cache = newSegmentCache(DEFAULT_SEGMENT_CACHE_MB);

    private final List<Thread> workers = new ArrayList<>();

    private final SegmentId id1 = new SegmentId(EMPTY_STORE, 0x0000000000000001L, 0xa000000000000001L);
    private final Segment segment1 = mock(Segment.class);
    private final SegmentId id2 = new SegmentId(EMPTY_STORE, 0x0000000000000002L, 0xa000000000000002L);
    private final Segment segment2 = mock(Segment.class);
    private final SegmentId id3 = new SegmentId(EMPTY_STORE, 0x0000000000000003L, 0xa000000000000003L);
    private final Segment segment3 = mock(Segment.class);

    {
        when(segment1.getSegmentId()).thenReturn(id1);
        when(segment1.estimateMemoryUsage()).thenReturn(1);
        when(segment2.getSegmentId()).thenReturn(id2);
        when(segment2.estimateMemoryUsage()).thenReturn(2);
        when(segment3.getSegmentId()).thenReturn(id3);
        when(segment3.estimateMemoryUsage()).thenReturn(DEFAULT_SEGMENT_CACHE_MB * 1024 * 1024);
    }

    @Test
    public void concurrentMissesShareOneLoad() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger loads = new AtomicInteger();
        Callable<Segment> loader = () -> {
            loads.incrementAndGet();
            loading.countDown();
            release.await();
            return segment1;
        };
        try {
            Worker<Segment> first = start(() -> cache.getSegment(id1, loader));
            assertTrue(loading.await(10, TimeUnit.SECONDS));
            Worker<Segment> second = start(() -> cache.getSegment(id1, loader));
            awaitBlocked(second);

            release.countDown();
            assertSame(segment1, first.get());
            assertSame(segment1, second.get());
            assertEquals(1, loads.get());
        } finally {
            release.countDown();
        }
    }


    @Test
    public void waiterLoadsItselfWhenConcurrentLoadFails() throws Exception {
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch fail = new CountDownLatch(1);
        try {
            Worker<Throwable> failing = start(failureOf(() -> cache.getSegment(id1, () -> {
                loading.countDown();
                fail.await();
                throw new SegmentReadInterruptedException("loader interrupted", new InterruptedException());
            })));
            assertTrue(loading.await(10, TimeUnit.SECONDS));

            AtomicInteger waiterLoads = new AtomicInteger();
            Worker<Segment> waiter = start(() -> cache.getSegment(id1, () -> {
                waiterLoads.incrementAndGet();
                return segment1;
            }));
            awaitBlocked(waiter);

            fail.countDown();
            assertTrue(failing.get().getCause() instanceof SegmentReadInterruptedException);
            assertSame(segment1, waiter.get());
            assertEquals(1, waiterLoads.get());
        } finally {
            fail.countDown();
        }
    }


    @Test(expected = SegmentNotFoundException.class)
    public void snfeFromUncachedSegment() {
        id1.getSegment();
    }

    @Test
    public void putTest() throws ExecutionException {
        cache.putSegment(segment1);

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
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));

        cache.clear();

        // Check that segment1 was evicted and needs reloading through the node store
        AtomicBoolean cached = new AtomicBoolean(true);
        assertEquals(segment1, cache.getSegment(id1, () -> {
            cached.set(false);
            return segment1;
        }));
        assertFalse(cached.get());

        // Assert that segment1 was loaded again
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));
    }

    @Test
    public void evictionDuringPut() throws Exception {
        cache.putSegment(segment3);
        awaitEviction(cache.getCacheStats(), 1);
        clearFastTier(cache);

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
    public void evictionDuringLoad() throws Exception {
        cache.getSegment(id3, () -> segment3);
        awaitEviction(cache.getCacheStats(), 1);
        clearFastTier(cache);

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
     * The fast tier keeps serving a segment after the weighted tier evicted it, and a hit there
     * does not touch the weighted tier.
     */
    @Test
    public void fastTierIsIndependentOfWeightedTier() throws Exception {
        cache.getSegment(id3, () -> segment3);
        awaitEviction(cache.getCacheStats(), 1);
        assertSame(segment3, cache.getSegment(id3, () -> failToLoad(id3)));
    }

    /**
     * Writes more segments than there are fast tier slots. The most recent ones are served by the
     * fast tier; the oldest one, whose slot was reused, falls through to the weighted tier. Fast
     * tier hits are not counted as requests, which tells the two apart.
     */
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

    @Test
    public void fastTierSlotCollisionReplacesOlderSegment() throws Exception {
        int slots = SegmentCache.fastSlotCount();
        Segment[] segments = new Segment[4 * slots];
        for (int i = 0; i < segments.length; i++) {
            SegmentId id = new SegmentId(EMPTY_STORE, i, 0xa000000000000000L + i);
            Segment segment = mock(Segment.class);
            when(segment.getSegmentId()).thenReturn(id);
            when(segment.estimateMemoryUsage()).thenReturn(1);
            segments[i] = segment;
            cache.putSegment(segment);
        }
        AbstractCacheStats stats = cache.getCacheStats();

        for (int i = segments.length - slots; i < segments.length; i++) {
            SegmentId id = segments[i].getSegmentId();
            assertSame(segments[i], cache.getSegment(id, () -> failToLoad(id)));
        }
        assertEquals(0, stats.getRequestCount());

        SegmentId oldest = segments[0].getSegmentId();
        assertSame(segments[0], cache.getSegment(oldest, () -> failToLoad(oldest)));
        assertEquals(1, stats.getRequestCount());
    }

    @Test
    public void fastSlotCountMustBePositivePowerOfTwo() {
        String property = SegmentCache.FAST_TIER_SLOTS_PROPERTY;
        String previous = System.getProperty(property);
        try {
            System.setProperty(property, "64");
            assertEquals(64, SegmentCache.fastSlotCount());
            for (String invalid : new String[] {"0", "-128", "100"}) {
                System.setProperty(property, invalid);
                assertEquals(SegmentCache.DEFAULT_FAST_TIER_SLOTS, SegmentCache.fastSlotCount());
            }
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    @Test
    public void unflushedSegmentIsReadableThroughItsId() {
        SegmentId id = new SegmentId(EMPTY_STORE, 7, 0xa000000000000007L);
        id.writing(segment1);
        assertSame(segment1, id.getSegment());
        id.flushed();
        try {
            id.getSegment();
            fail("flushed segment must be read from the store");
        } catch (SegmentNotFoundException expected) {
        }
    }

    private static void clearFastTier(SegmentCache cache) {
        cache.clearFastTier();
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

        // fast tier hits are not counted
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));
        assertEquals(0, stats.getHitCount());
        clearFastTier(cache);
        assertEquals(segment1, cache.getSegment(id1, () -> failToLoad(id1)));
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

    private record Worker<T>(Thread thread, FutureTask<T> task) {
        T get() throws Exception {
            return task.get(10, TimeUnit.SECONDS);
        }
    }

    private <T> Worker<T> start(Callable<T> callable) {
        FutureTask<T> task = new FutureTask<>(callable);
        Thread thread = new Thread(task, "segment-cache-test-worker");
        thread.setDaemon(true);
        workers.add(thread);
        thread.start();
        return new Worker<>(thread, task);
    }

    @After
    public void joinWorkers() throws InterruptedException {
        for (Thread worker : workers) {
            worker.interrupt();
            worker.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    private static Callable<Throwable> failureOf(Callable<?> callable) {
        return () -> {
            try {
                callable.call();
                return null;
            } catch (Throwable t) {
                return t;
            }
        };
    }

    /** Waits until the worker is blocked, e.g. waiting for another thread's load. */
    private static void awaitBlocked(Worker<?> worker) {
        await(() -> {
            Thread.State state = worker.thread().getState();
            return state == Thread.State.WAITING || state == Thread.State.BLOCKED;
        }, "worker did not block");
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
