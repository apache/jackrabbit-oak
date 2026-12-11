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

import static java.util.Objects.requireNonNull;
import static org.apache.jackrabbit.oak.segment.CacheWeights.segmentWeight;

import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import org.apache.jackrabbit.oak.cache.AbstractCacheStats;
import org.apache.jackrabbit.oak.cache.api.Cache;
import org.apache.jackrabbit.oak.cache.api.CacheBuilder;
import org.apache.jackrabbit.oak.cache.api.CacheStatsSnapshot;
import org.apache.jackrabbit.oak.cache.api.EvictionCause;
import org.apache.jackrabbit.oak.commons.properties.SystemPropertySupplier;
import org.apache.jackrabbit.oak.segment.CacheWeights.SegmentCacheWeigher;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * A cache for {@link SegmentId#isDataSegmentId() data} {@link Segment}
 * instances by their {@link SegmentId}. This cache ignores {@link
 * SegmentId#isBulkSegmentId() bulk} segments.
 * <p>
 * The cache has two independent tiers: a small lock-free, direct-mapped array of
 * recently used segments, backed by a weighted cache that decides eviction.
 * Hits on the first tier do not touch the second. The first tier is only emptied by {@link #clear()}.
 * <p>
 * Memory footprint of the weighted tier is bounded by {@code cacheSizeMB}. Fast tier slots can keep
 * additional {@code Segment} objects alive after the weighted tier evicted them. At most, this can
 * result in an additional overhead of {@code slots * MAX_SEGMENT_SIZE}, but significantly less in
 * the common case.
 */
public abstract class SegmentCache {

    /**
     * Default maximum weight of this cache in MB.
     */
    public static final int DEFAULT_SEGMENT_CACHE_MB = 256;

    /**
     * Default number of fast tier slots.
     */
    static final int DEFAULT_FAST_TIER_SLOTS = 256;

    public static final String FAST_TIER_SLOTS_PROPERTY = "oak.segment.cache.fastSlots";

    private static final String NAME = "Segment Cache";

    /**
     * Create a new segment cache of the given size. Returns an always empty
     * cache for {@code cacheSizeMB <= 0}.
     *
     * @param cacheSizeMB size of the cache in megabytes.
     */
    @NotNull
    public static SegmentCache newSegmentCache(long cacheSizeMB) {
        if (cacheSizeMB > 0) {
            return new NonEmptyCache(cacheSizeMB);
        } else {
            return new EmptyCache();
        }
    }

    /**
     * Retrieve a segment from the cache or load it and cache it if not yet in
     * the cache.
     *
     * @param id     the id of the segment
     * @param loader the loader to load the segment if not yet in the cache
     * @return the segment identified by {@code id}
     * @throws ExecutionException when {@code loader} failed to load an segment
     */
    @NotNull
    public Segment getSegment(@NotNull SegmentId id, @NotNull Callable<Segment> loader)
    throws ExecutionException {
        return getSegment(id, k -> loader.call());
    }

    /**
     * Like {@link #getSegment(SegmentId, Callable)}, but callers can provide a reusable loader.
     */
    @NotNull
    public abstract Segment getSegment(@NotNull SegmentId id, @NotNull Loader loader)
    throws ExecutionException;

    /**
     * Loads the segment with the given id.
     */
    @FunctionalInterface
    public interface Loader {
        @NotNull
        Segment load(@NotNull SegmentId id) throws Exception;
    }

    @TestOnly
    void clearFastTier() {}

    /**
     * Returns the segment if it is in either tier, without loading it.
     */
    @Nullable
    public abstract Segment getSegmentIfPresent(@NotNull SegmentId id);

    /**
     * Put a segment into the cache. This method does nothing for {@link
     * SegmentId#isBulkSegmentId() bulk} segments.
     *
     * @param segment the segment to cache
     */
    public abstract void putSegment(@NotNull Segment segment);

    /**
     * Clear all segment from the cache
     */
    public abstract void clear();

    /**
     * @return Statistics for this cache.
     */
    @NotNull
    public abstract AbstractCacheStats getCacheStats();

    /**
     * Number of fast tier slots: {@link #DEFAULT_FAST_TIER_SLOTS} unless overridden with the
     * {@link #FAST_TIER_SLOTS_PROPERTY} system property, which must be a positive power of two;
     * invalid values fall back to the default.
     */
    static int fastSlotCount() {
        return SystemPropertySupplier.create(FAST_TIER_SLOTS_PROPERTY, DEFAULT_FAST_TIER_SLOTS)
            .validateWith(slots -> slots > 0 && Integer.bitCount(slots) == 1)
            .get();
    }

    private static class NonEmptyCache extends SegmentCache {

        /**
         * Simple array-based, lock-free fast cache.
         */
        private final Segment[] fastCache;

        /**
         * Weighted cache tier with access-based eviction policy.
         */
        @NotNull
        private final Cache<SegmentId, Segment> weightedCache;

        /**
         * Statistics of this cache. Do to the special access patter (see class
         * comment), we cannot rely on {@link Cache#stats()}.
         */
        @NotNull
        private final Stats stats;

        /**
         * Create a new cache of the given size.
         *
         * @param cacheSizeMB size of the cache in megabytes.
         */
        private NonEmptyCache(long cacheSizeMB) {
            long maximumWeight = cacheSizeMB * 1024 * 1024;
            this.weightedCache = CacheBuilder.<SegmentId, Segment>newBuilder()
                    .asyncMaintenance(SegmentCacheMaintenance.isAsyncEnabled())
                    .maximumWeight(maximumWeight)
                    .weigher(new SegmentCacheWeigher())
                    .evictionListener(this::onRemove)
                    .build();
            this.fastCache = new Segment[fastSlotCount()];
            this.stats = new Stats(NAME, maximumWeight, weightedCache::estimatedSize);
        }

        @Override
        void clearFastTier() {
            Arrays.fill(fastCache, null);
        }

        private int slot(@NotNull SegmentId id) {
            return id.hashCode() & (fastCache.length - 1);
        }

        /**
         * Removal handler called whenever an item is evicted from the weighted cache.
         */
        private void onRemove(@NotNull SegmentId key, Segment value, @NotNull EvictionCause cause) {
            boolean wasEvicted = (cause != EvictionCause.REPLACED && cause != EvictionCause.EXPLICIT);
            if (wasEvicted) {
                stats.evictionCount.increment();
            }
            if (value != null) {
                stats.currentWeight.add(-segmentWeight(value));
            }
        }

        @Override
        @NotNull
        public Segment getSegment(@NotNull SegmentId id, @NotNull Loader loader) throws ExecutionException {
            if (!id.isDataSegmentId()) {
                try {
                    return loader.load(id);
                } catch (Exception e) {
                    throw new ExecutionException(e);
                }
            }

            Segment cached = fastCache[slot(id)];
            if (cached != null && cached.getSegmentId() == id) {
                return cached;
            }

            // check getIfPresent first to avoid loader mapping function allocation when possible
            Segment segment = weightedCache.getIfPresent(id);
            if (segment != null) {
                stats.hitCount.increment();
                fastCache[slot(id)] = segment;
                return segment;
            }

            try {
                segment = requireNonNull(weightedCache.get(id, k -> {
                    try {
                        Segment loaded = loadSegment(id, loader);
                        stats.currentWeight.add(segmentWeight(loaded));
                        return loaded;
                    } catch (ExecutionException e) {
                        throw new CheckedLoadFailure(e);
                    }
                }));
            } catch (CheckedLoadFailure e) {
                throw e.failure;
            }
            fastCache[slot(id)] = segment;
            return segment;
        }

        @Override
        @Nullable
        public Segment getSegmentIfPresent(@NotNull SegmentId id) {
            if (!id.isDataSegmentId()) {
                return null;
            }
            Segment cached = fastCache[slot(id)];
            if (cached != null && cached.getSegmentId() == id) {
                return cached;
            }
            Segment segment = weightedCache.getIfPresent(id);
            if (segment != null) {
                stats.hitCount.increment();
                fastCache[slot(id)] = segment;
            }
            return segment;
        }

        private @NotNull Segment loadSegment(@NotNull SegmentId id, @NotNull Loader loader) throws ExecutionException {
            try {
                long t0 = System.nanoTime();
                Segment segment = loader.load(id);
                stats.loadTime.add(System.nanoTime() - t0);
                stats.loadSuccessCount.increment();
                stats.missCount.increment();
                return segment;
            } catch (RuntimeException e) {
                stats.loadExceptionCount.increment();
                // Preserve the former Guava cache exception shape (FileStore RNE handling relies on it).
                throw new SegmentCacheLoaderException(e);
            } catch (Exception e) {
                stats.loadExceptionCount.increment();
                throw new ExecutionException(e);
            }
        }

        @Override
        public void putSegment(@NotNull Segment segment) {
            SegmentId id = segment.getSegmentId();

            if (id.isDataSegmentId()) {
                // Putting the segment into the cache can cause it to be evicted
                // right away again. Therefore, we need to update the current
                // weight *before* putting the segment into the cache.
                // This ensures that the current weight is only decremented
                // by the eviction callback *after* it was incremented.
                stats.currentWeight.add(segmentWeight(segment));
                weightedCache.put(id, segment);
                fastCache[slot(id)] = segment;
            }
        }

        @Override
        public void clear() {
            Arrays.fill(fastCache, null);
            weightedCache.invalidateAll();
            // Best-effort: cleanUp() doesn't wait for async removal callbacks, so some segments may
            // stay reachable briefly, limiting what the following System.gc() hint reclaims.
            weightedCache.cleanUp();
        }

        @Override
        @NotNull
        public AbstractCacheStats getCacheStats() {
            return stats;
        }

    }

    /** Carries a checked loader failure out of Caffeine's mapping function. */
    private static final class CheckedLoadFailure extends RuntimeException {
        private final ExecutionException failure;

        private CheckedLoadFailure(ExecutionException failure) {
            super(failure);
            this.failure = failure;
        }
    }

    private static final class SegmentCacheLoaderException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private SegmentCacheLoaderException(@NotNull Exception cause) {
            super(cause);
        }
    }

    /** An always empty cache */
    private static class EmptyCache extends SegmentCache {
        private final Stats stats = new Stats(NAME, 0, () -> 0L);

        @NotNull
        @Override
        public Segment getSegment(@NotNull SegmentId id, @NotNull Loader loader)
        throws ExecutionException {
            long t0 = System.nanoTime();
            try {
                stats.missCount.increment();
                Segment segment = loader.load(id);
                stats.loadSuccessCount.increment();
                return segment;
            } catch (Exception e) {
                stats.loadExceptionCount.increment();
                throw new ExecutionException(e);
            } finally {
                stats.loadTime.add(System.nanoTime() - t0);
            }
        }

        @Override
        @Nullable
        public Segment getSegmentIfPresent(@NotNull SegmentId id) {
            return null;
        }

        @Override
        public void putSegment(@NotNull Segment segment) {}

        @Override
        public void clear() {}

        @NotNull
        @Override
        public AbstractCacheStats getCacheStats() {
            return stats;
        }

    }

    /**
     * Statistics of this cache. Fast tier hits are not counted.
     */
    private static class Stats extends AbstractCacheStats {
        private final long maximumWeight;

        @NotNull
        private final Supplier<Long> elementCount;

        @NotNull
        final LongAdder currentWeight = new LongAdder();

        @NotNull
        final LongAdder loadSuccessCount = new LongAdder();

        @NotNull
        final LongAdder loadExceptionCount = new LongAdder();

        @NotNull
        final LongAdder loadTime = new LongAdder();

        @NotNull
        final LongAdder evictionCount = new LongAdder();

        @NotNull
        final LongAdder hitCount = new LongAdder();

        @NotNull
        final LongAdder missCount = new LongAdder();

        protected Stats(@NotNull String name, long maximumWeight, @NotNull Supplier<Long> elementCount) {
            super(name);
            this.maximumWeight = maximumWeight;
            this.elementCount = requireNonNull(elementCount);
        }

        @Override
        protected CacheStatsSnapshot getCurrentStats() {
            return new CacheStatsSnapshot(
                    hitCount.longValue(),
                    missCount.longValue(),
                    loadSuccessCount.longValue(),
                    loadExceptionCount.longValue(),
                    loadTime.longValue(),
                    evictionCount.longValue()
            );
        }

        @Override
        public long getElementCount() {
            return elementCount.get();
        }

        @Override
        public long getMaxTotalWeight() {
            return maximumWeight;
        }

        @Override
        public long estimateCurrentWeight() {
            return currentWeight.longValue();
        }
    }
}
