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
import static java.lang.Integer.getInteger;
import static org.apache.jackrabbit.oak.commons.internal.function.Suppliers.memoize;
import static org.apache.jackrabbit.oak.segment.RecordCache.newRecordCache;

import java.util.Iterator;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Predicate;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.apache.jackrabbit.oak.api.jmx.CacheStatsMBean;
import org.apache.jackrabbit.oak.cache.api.CacheStatsSnapshot;
import org.apache.jackrabbit.oak.commons.collections.IteratorUtils;
import org.apache.jackrabbit.oak.commons.properties.SystemPropertySupplier;
import org.apache.jackrabbit.oak.segment.file.PriorityCache;
import org.apache.jackrabbit.oak.stats.CounterStats;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.apache.jackrabbit.oak.stats.StatsOptions;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;



/**
 * Instances of this class manage the deduplication caches used by the {@link
 * SegmentWriter} to avoid writing multiple copies of the same record. The
 * caches are striped into generations with one generation per gc cycle. This
 * avoids records old generations being reused.
 */
public abstract class WriterCacheManager {

    static final String PREVENT_DEDUPLICATION_FORWARD_REFERENCES =
            "oak.segmentNodeStore.preventDeduplicationForwardReferences";

    @Nullable
    private final PendingSegmentTracker pendingSegments;

    protected WriterCacheManager() {
        this(Boolean.TRUE.equals(SystemPropertySupplier.create(PREVENT_DEDUPLICATION_FORWARD_REFERENCES, true).get())
                ? new PendingSegmentTracker() : null);
    }

    private WriterCacheManager(@Nullable PendingSegmentTracker pendingSegments) {
        this.pendingSegments = pendingSegments;
    }

    @Nullable
    final PendingSegmentTracker pendingSegments() {
        return pendingSegments;
    }

    /**
     * Default size of the string cache, used as default for OSGi config.
     */
    static final int DEFAULT_STRING_CACHE_SIZE_OSGi = 15000;

    /**
     * Default size of the string cache.
     * @see #getStringCache(int)
     */
    public static final int DEFAULT_STRING_CACHE_SIZE = getInteger(
            "oak.tar.stringsCacheSize", DEFAULT_STRING_CACHE_SIZE_OSGi);

    /**
     * Default size of the template cache, used as default for OSGi config.
     */
    static final int DEFAULT_TEMPLATE_CACHE_SIZE_OSGi = 3000;

    /**
     * Default size of the template cache.
     * @see #getTemplateCache(int)
     */
    public static final int DEFAULT_TEMPLATE_CACHE_SIZE = getInteger(
            "oak.tar.templatesCacheSize", DEFAULT_TEMPLATE_CACHE_SIZE_OSGi);

    /**
     * Default size of the node deduplication cache, used as default for OSGi
     * config.
     */
    static final int DEFAULT_NODE_CACHE_SIZE_OSGi = 1048576;

    /**
     * Default size of the node deduplication cache.
     * @see #getNodeCache(int)
     */
    public static final int DEFAULT_NODE_CACHE_SIZE = getInteger(
            "oak.tar.nodeCacheSize", DEFAULT_NODE_CACHE_SIZE_OSGi);

    /**
     * @return  cache for string records of the given {@code generation} and {@code operation}.
     */
    @NotNull
    public abstract Cache<String, RecordId> getStringCache(int generation);

    /**
     * @param generation
     * @return  cache for template records of the given {@code generation} and {@code operation}.
     */
    @NotNull
    public abstract Cache<Template, RecordId> getTemplateCache(int generation);

    /**
     * @return  cache for node records of the given {@code generation} and {@code operation}.
     */
    @NotNull
    public abstract Cache<String, RecordId> getNodeCache(int generation);

    Cache<String, RecordId> getStringCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
        return stagingCache(generation, () -> getStringCache(generation), PendingSegmentTracker.Kind.STRING,
                canReusePending);
    }

    Cache<Template, RecordId> getTemplateCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
        return stagingCache(generation, () -> getTemplateCache(generation), PendingSegmentTracker.Kind.TEMPLATE,
                canReusePending);
    }

    Cache<String, RecordId> getNodeCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
        return stagingCache(generation, () -> getNodeCache(generation), PendingSegmentTracker.Kind.NODE,
                canReusePending);
    }

    private <K> Cache<K, RecordId> stagingCache(int generation, Supplier<Cache<K, RecordId>> cache,
            PendingSegmentTracker.Kind kind, @Nullable Predicate<SegmentId> canReusePending) {
        if (pendingSegments == null || canReusePending == null) {
            return cache.get();
        }
        return pendingSegments.stagingCache(generation, cache, kind, canReusePending);
    }

    final long staged(PendingSegmentTracker.Kind kind) {
        return pendingSegments == null ? 0 : pendingSegments.staged(kind);
    }

    final long stagedWeight(PendingSegmentTracker.Kind kind) {
        return pendingSegments == null ? 0 : pendingSegments.stagedWeight(kind);
    }

    /**
     * Enable access statistics for this cache. The instance returned by from
     * this method delegates back to this instance and adds access statistics
     * via the passed {@code statisticsProvider}.
     * @param name
     * @param statisticsProvider
     * @return  an instance of this cache with access statistics enabled.
     */
    @NotNull
    public WriterCacheManager withAccessTracking(
            @NotNull String name,
            @NotNull StatisticsProvider statisticsProvider) {
        return new AccessTrackingCacheManager(requireNonNull(name), requireNonNull(statisticsProvider), this);
    }

    /**
     * @return  statistics for the string cache or {@code null} if not available.
     */
    @Nullable
    public CacheStatsMBean getStringCacheStats() {
        return null;
    }

    /**
     * @return  statistics for the template cache or {@code null} if not available.
     */
    @Nullable
    public CacheStatsMBean getTemplateCacheStats() {
        return null;
    }

    /**
     * @return  statistics for the node cache or {@code null} if not available.
     */
    @Nullable
    public CacheStatsMBean getNodeCacheStats() {
        return null;
    }

    /**
     * Get occupancy information for the node deduplication cache indicating occupancy and
     * evictions per priority.
     * @return  occupancy information for the node deduplication cache.
     */
    @Nullable
    public String getNodeCacheOccupancyInfo() { return null; }

    /**
     * This implementation of {@link WriterCacheManager} returns empty caches
     * of size 0.
     * @see #INSTANCE
     */
    public static class Empty extends WriterCacheManager {

        /**
         * Singleton instance of {@link Empty}
         */
        public static final WriterCacheManager INSTANCE = new Empty();

        private final RecordCache<String> stringCache = newRecordCache(0);
        private final RecordCache<Template> templateCache = newRecordCache(0);

        private Empty() {
            super(null);
        }

        /**
         * @return  empty cache of size 0
         */
        @NotNull
        @Override
        public RecordCache<String> getStringCache(int generation) {
            return stringCache;
        }

        /**
         * @return  empty cache of size 0
         */
        @NotNull
        @Override
        public RecordCache<Template> getTemplateCache(int generation) {
            return templateCache;
        }

        /**
         * @return  a {@code Cache} cache that is always empty
         */
        @NotNull
        @Override
        public Cache<String, RecordId> getNodeCache(int generation) {
            return new Cache<>() {
                @Override
                public void put(@NotNull String stableId, @NotNull RecordId recordId, byte cost) { }

                @Override
                public void put(@NotNull String key, @NotNull RecordId value) {
                    throw new UnsupportedOperationException();
                }

                @Nullable
                @Override
                public RecordId get(@NotNull String stableId) { return null; }
            };
        }
    }

    /**
     * This implementation of {@link WriterCacheManager} returns
     * {@link RecordCache} instances for the string and template cache
     * and {@link Cache} instance for the node cache.
     */
    public static class Default extends WriterCacheManager {
        /**
         * Cache of recently stored string records, used to avoid storing duplicates
         * of frequently occurring data.
         */
        private final Generations<RecordCache<String>> stringCaches;

        /**
         * Cache of recently stored template records, used to avoid storing
         * duplicates of frequently occurring data.
         */
        private final Generations<RecordCache<Template>> templateCaches;

        /**
         * Cache of recently stored nodes to avoid duplicating linked nodes (i.e. checkpoints)
         * during compaction.
         */
        private final Supplier<PriorityCache<String, RecordId>> nodeCache;

        /**
         * New instance using the passed factories for creating cache instances.
         * The factories will be invoked exactly once when a generation of a
         * cache is requested that has not been requested before.
         *
         * @param stringCacheFactory       factory for the string cache
         * @param templateCacheFactory     factory for the template cache
         * @param nodeCacheFactory         factory for the node cache
         */
        public Default(
                @NotNull Supplier<RecordCache<String>> stringCacheFactory,
                @NotNull Supplier<RecordCache<Template>> templateCacheFactory,
                @NotNull Supplier<PriorityCache<String, RecordId>> nodeCacheFactory) {
            this.stringCaches = new Generations<>(stringCacheFactory);
            this.templateCaches = new Generations<>(templateCacheFactory);
            this.nodeCache = memoize(nodeCacheFactory);
        }

        /**
         * New instance using the default factories {@link RecordCache#factory(int)}
         * and {@link PriorityCache#factory(int)} with the sizes
         * {@link #DEFAULT_STRING_CACHE_SIZE}, {@link #DEFAULT_TEMPLATE_CACHE_SIZE}
         * and {@link #DEFAULT_NODE_CACHE_SIZE}.
         */
        public Default() {
            this(RecordCache.factory(DEFAULT_STRING_CACHE_SIZE),
                    RecordCache.factory(DEFAULT_TEMPLATE_CACHE_SIZE),
                    PriorityCache.factory(DEFAULT_NODE_CACHE_SIZE));
        }

        private static class Generations<T> implements Iterable<T> {
            private final ConcurrentMap<Integer, Supplier<T>> generations = new ConcurrentHashMap<>();
            private final Supplier<T> cacheFactory;

            Generations(@NotNull Supplier<T> cacheFactory) {
                this.cacheFactory = requireNonNull(cacheFactory);
            }

            T getGeneration(final int generation) {
                // Preemptive check to limit the number of wasted (Memoizing)Supplier instances
                if (!generations.containsKey(generation)) {
                    generations.putIfAbsent(generation, memoize(cacheFactory));
                }
                return generations.get(generation).get();
            }

            @NotNull
            @Override
            public Iterator<T> iterator() {
                return IteratorUtils.transform(generations.values().iterator(),
                        Supplier::get);
            }

            void evictGenerations(@NotNull Predicate<Integer> evict) {
                Iterator<Integer> it = generations.keySet().iterator();
                while (it.hasNext()) {
                    if (evict.test(it.next())) {
                        it.remove();
                    }
                }
            }
        }

        @NotNull
        @Override
        public Cache<String, RecordId> getStringCache(int generation) {
            return stringCaches.getGeneration(generation);
        }

        @NotNull
        @Override
        public Cache<Template, RecordId> getTemplateCache(int generation) {
            return templateCaches.getGeneration(generation);
        }

        private PriorityCache<String, RecordId> nodeCache() {
            return nodeCache.get();
        }

        @Override
        @NotNull
        public Cache<String, RecordId> getNodeCache(final int generation) {
            return new Cache<>() {
                @Override
                public void put(@NotNull String stableId, @NotNull RecordId recordId, byte cost) {
                    nodeCache().put(stableId, recordId, generation, cost);
                }

                @Override
                public void put(@NotNull String key, @NotNull RecordId value) {
                    throw new UnsupportedOperationException();
                }

                @Nullable
                @Override
                public RecordId get(@NotNull String stableId) {
                    return nodeCache().get(stableId, generation);
                }

                @Override
                public int capacity() {
                    return nodeCache().capacity();
                }

                @Override
                public int weigh(@NotNull String stableId, @NotNull RecordId recordId) {
                    return nodeCache().weigh(stableId, recordId);
                }

                @Override
                public void pendingHit() {
                    nodeCache().pendingHit();
                }
            };
        }

        @Nullable
        @Override
        public CacheStatsMBean getStringCacheStats() {
            return recordCacheStats("String deduplication cache stats", stringCaches,
                    PendingSegmentTracker.Kind.STRING);
        }

        @Nullable
        @Override
        public CacheStatsMBean getTemplateCacheStats() {
            return recordCacheStats("Template deduplication cache stats", templateCaches,
                    PendingSegmentTracker.Kind.TEMPLATE);
        }

        private <T> RecordCacheStats recordCacheStats(String name, Iterable<RecordCache<T>> caches,
                PendingSegmentTracker.Kind kind) {
            LongSupplier sizes = accumulateRecordCacheSizes(caches);
            LongSupplier weights = accumulateRecordCacheWeights(caches);
            return new RecordCacheStats(name, accumulateRecordCacheStats(caches),
                    () -> sizes.getAsLong() + staged(kind), () -> weights.getAsLong() + stagedWeight(kind));
        }

        @NotNull
        private static <T> Supplier<CacheStatsSnapshot> accumulateRecordCacheStats(
                final Iterable<RecordCache<T>> caches) {
            return () -> {
                CacheStatsSnapshot stats = new CacheStatsSnapshot(0, 0, 0, 0, 0, 0);
                for (RecordCache<?> cache : caches) {
                    stats = stats.plus(cache.getStats());
                }
                return stats;
            };
        }

        @NotNull
        public static <T> LongSupplier accumulateRecordCacheSizes(
                final Iterable<RecordCache<T>> caches) {
            return () -> {
                long size = 0;
                for (RecordCache<?> cache : caches) {
                    size += cache.size();
                }
                return size;
            };
        }

        @NotNull
        public static <T> LongSupplier accumulateRecordCacheWeights(
                final Iterable<RecordCache<T>> caches) {
            return () -> {
                long size = 0;
                for (RecordCache<?> cache : caches) {
                    size += cache.estimateCurrentWeight();
                }
                return size;
            };
        }

        @Nullable
        @Override
        public CacheStatsMBean getNodeCacheStats() {
            return new RecordCacheStats("Node deduplication cache stats",
                    () -> nodeCache().getStats(),
                    () -> nodeCache().size() + staged(PendingSegmentTracker.Kind.NODE),
                    () -> nodeCache().estimateCurrentWeight() + stagedWeight(PendingSegmentTracker.Kind.NODE));
        }

        /**
         * Remove all cache generations matching the passed {@code generations} predicate.
         * @param generations
         */
        protected final void evictCaches(Predicate<Integer> generations) {
            PendingSegmentTracker pending = pendingSegments();
            if (pending == null) {
                purgePublished(generations);
            } else {
                pending.evict(generations::test, () -> purgePublished(generations));
            }
        }

        private void purgePublished(Predicate<Integer> generations) {
            stringCaches.evictGenerations(generations);
            templateCaches.evictGenerations(generations);
            nodeCache().purgeGenerations(generations);
        }

    }

    /**
     * Wrapper wrapping all caches returned by a {@link WriterCacheManager}
     * into a {@link CacheAccessTracker}.
     */
    private static class AccessTrackingCacheManager extends WriterCacheManager {
        @NotNull
        private final WriterCacheManager delegate;

        @NotNull
        private final CounterStats stringAccessCount;
        @NotNull
        private final CounterStats stringMissCount;
        @NotNull
        private final CounterStats templateAccessCount;
        @NotNull
        private final CounterStats templateMissCount;
        @NotNull
        private final CounterStats nodeAccessCount;
        @NotNull
        private final CounterStats nodeMissCount;

        /**
         * Create a new instance. The {@code name} passed is used to prepend to the
         * names used to expose the access statistics. The statistics are registered once,
         * here, rather than on every {@link #getStringCache(int) getStringCache}/
         * {@link #getTemplateCache(int) getTemplateCache}/{@link #getNodeCache(int) getNodeCache}
         * call - those run once per record written, and eagerly registering the statistics
         * avoids repeating that (relatively expensive) work on every write.
         *
         * @param name                 name under which to expose the access statistics
         * @param statisticsProvider   statistics provider where the access statistics is recorded to
         * @param delegate             the underlying, wrapped cache manager
         *
         * @see #getStringCache(int)
         * @see #getTemplateCache(int)
         * @see #getNodeCache(int)
         */
        public AccessTrackingCacheManager(
                @NotNull String name,
                @NotNull StatisticsProvider statisticsProvider,
                @NotNull WriterCacheManager delegate) {
            super(delegate.pendingSegments);
            this.delegate = delegate;
            this.stringAccessCount = statisticsProvider.getCounterStats(
                    "oak.segment.string-deduplication-cache-" + name + ".access-count", StatsOptions.DEFAULT);
            this.stringMissCount = statisticsProvider.getCounterStats(
                    "oak.segment.string-deduplication-cache-" + name + ".miss-count", StatsOptions.DEFAULT);
            this.templateAccessCount = statisticsProvider.getCounterStats(
                    "oak.segment.template-deduplication-cache-" + name + ".access-count", StatsOptions.DEFAULT);
            this.templateMissCount = statisticsProvider.getCounterStats(
                    "oak.segment.template-deduplication-cache-" + name + ".miss-count", StatsOptions.DEFAULT);
            this.nodeAccessCount = statisticsProvider.getCounterStats(
                    "oak.segment.node-deduplication-cache-" + name + ".access-count", StatsOptions.DEFAULT);
            this.nodeMissCount = statisticsProvider.getCounterStats(
                    "oak.segment.node-deduplication-cache-" + name + ".miss-count", StatsOptions.DEFAULT);
        }

        /**
         * @return the delegate's cache for {@code generation}, wrapped to track access
         * statistics under {@code "oak.segment.string-deduplication-cache-" + name}.
         * Called afresh for every record written, so the delegate cache for
         * {@code generation} is always looked up here rather than memoized, keeping it
         * from ever going stale (e.g. after the delegate evicts and recreates it).
         */
        @NotNull
        @Override
        public Cache<String, RecordId> getStringCache(int generation) {
            return getStringCache(generation, null);
        }

        @Override
        Cache<String, RecordId> getStringCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
            return new CacheAccessTracker<>(delegate.getStringCache(generation, canReusePending),
                    stringAccessCount, stringMissCount);
        }

        /**
         * @return the delegate's cache for {@code generation}, wrapped to track access
         * statistics under {@code "oak.segment.template-deduplication-cache-" + name}.
         * Called afresh for every record written, so the delegate cache for
         * {@code generation} is always looked up here rather than memoized, keeping it
         * from ever going stale (e.g. after the delegate evicts and recreates it).
         */
        @NotNull
        @Override
        public Cache<Template, RecordId> getTemplateCache(int generation) {
            return getTemplateCache(generation, null);
        }

        @Override
        Cache<Template, RecordId> getTemplateCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
            return new CacheAccessTracker<>(delegate.getTemplateCache(generation, canReusePending),
                    templateAccessCount, templateMissCount);
        }

        /**
         * @return the delegate's cache for {@code generation}, wrapped to track access
         * statistics under {@code "oak.segment.node-deduplication-cache-" + name}.
         * Called afresh for every record written, so the delegate cache for
         * {@code generation} is always looked up here rather than memoized, keeping it
         * from ever going stale (e.g. after the delegate evicts and recreates it).
         */
        @NotNull
        @Override
        public Cache<String, RecordId> getNodeCache(int generation) {
            return getNodeCache(generation, null);
        }

        @Override
        Cache<String, RecordId> getNodeCache(int generation, @Nullable Predicate<SegmentId> canReusePending) {
            return new CacheAccessTracker<>(delegate.getNodeCache(generation, canReusePending),
                    nodeAccessCount, nodeMissCount);
        }
    }
}
