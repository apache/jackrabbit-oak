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

import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import org.apache.jackrabbit.oak.cache.api.CacheBuilder;
import org.apache.jackrabbit.oak.cache.api.CacheStatsSnapshot;
import org.apache.jackrabbit.oak.cache.api.Weigher;
import org.jetbrains.annotations.NotNull;

/**
 * Partial mapping of keys of type {@code K} to values of type {@link RecordId}. This is
 * typically used for de-duplicating values that have already been persisted and thus
 * already have a {@code RecordId}.
 * @param <K>
 */
public abstract class RecordCache<K> implements Cache<K, RecordId> {
    /**
     * @return number of mappings
     */
    public abstract long size();

    public abstract long estimateCurrentWeight();

    abstract void cleanUp();

    @Override
    public void put(@NotNull K key, @NotNull RecordId value, byte cost) {
        throw new UnsupportedOperationException();
    }

    /**
     * @return  access statistics for this cache
     */
    @NotNull
    public abstract CacheStatsSnapshot getStats();

    /**
     * Factory method for creating {@code RecordCache} instances. The returned
     * instances are all thread safe. They implement a simple LRU behaviour where
     * the least recently accessed mapping would be replaced when inserting a
     * new mapping would exceed {@code size}.
     *
     * @return  A new {@code RecordCache} instance of the given {@code size}.
     */
    @NotNull
    public static <T> RecordCache<T> newRecordCache(int size) {
        if (size <= 0) {
            return new Empty<>();
        } else {
            return new Default<>(size, CacheWeights.noopWeigher());
        }
    }

    /**
     * @param size size of the cache
     * @param weigher   Needed to provide an estimation of the cache weight in memory
     * @return  A factory returning {@code RecordCache} instances of the given {@code size}
     *          when invoked.
     * @see #newRecordCache(int)
     */
    @NotNull
    public static <T> Supplier<RecordCache<T>> factory(int size, @NotNull Weigher<T, RecordId> weigher) {
        if (size <= 0) {
            return Empty.emptyFactory();
        } else {
            return Default.defaultFactory(size, requireNonNull(weigher));
        }
    }

    /**
     * @param size size of the cache
     * @return  A factory returning {@code RecordCache} instances of the given {@code size}
     *          when invoked.
     * @see #newRecordCache(int)
     */
    @NotNull
    public static <T> Supplier<RecordCache<T>> factory(int size) {
        if (size <= 0) {
            return Empty.emptyFactory();
        } else {
            return Default.defaultFactory(size, CacheWeights.noopWeigher());
        }
    }

    final boolean isEnabled() {
        return !(this instanceof Empty<?>);
    }

    private static class Empty<T> extends RecordCache<T> {
        @NotNull
        private final LongAdder missCount = new LongAdder();

        static final <T> Supplier<RecordCache<T>> emptyFactory() {
            return Empty::new;
        }

        @Override
        public @NotNull CacheStatsSnapshot getStats() {
            return new CacheStatsSnapshot(0, missCount.sum(), 0, 0, 0, 0);
        }

        @Override
        public void put(@NotNull T key, @NotNull RecordId value) { }

        @Override
        public RecordId get(@NotNull T key) {
            missCount.increment();
            return null;
        }

        @Override
        public long size() {
            return 0;
        }

        @Override
        public long estimateCurrentWeight() {
            return -1;
        }

        @Override
        void cleanUp() {
            // it is an empty queue, so nothing to clean here
        }
    }

    private static class Default<K> extends RecordCache<K> {
        private final int capacity;

        @NotNull
        private final org.apache.jackrabbit.oak.cache.api.Cache<K, RecordId> cache;

        @NotNull
        private final Weigher<K, RecordId> weigher;
        @NotNull
        private final LongAdder weight = new LongAdder();
        @NotNull
        private final LongAdder loadCount = new LongAdder();
        @NotNull
        private final LongAdder pendingHits = new LongAdder();

        @Override
        public @NotNull CacheStatsSnapshot getStats() {
            // A newer pending-hit correction must not be applied to an older backing snapshot.
            long pending = pendingHits.sum();
            CacheStatsSnapshot snapshot = cache.stats();
            // any addition to the cache counts as load by our definition
            return new CacheStatsSnapshot(snapshot.hitCount() + pending, snapshot.missCount() - pending,
                    loadCount.sum(), 0, 0, snapshot.evictionCount());
        }

        static <K> Supplier<RecordCache<K>> defaultFactory(final int size, @NotNull final Weigher<K, RecordId> weigher) {
            return () -> new Default<>(size, requireNonNull(weigher));
        }

        Default(final int size, @NotNull final Weigher<K, RecordId> weigher) {
            this.capacity = size;
            this.weigher = weigher;
            this.cache = CacheBuilder.<K, RecordId>newBuilder()
                    .asyncMaintenance(SegmentCacheMaintenance.isAsyncEnabled())
                    .maximumSize(size * 4L / 3)
                    .initialCapacity(size)
                    .recordStats()
                    .evictionListener((k, v, cause) -> {
                        if (v != null) {
                            weight.add(-weigher.weigh(k, v));
                        }
                    })
                    .build();
        }

        @Override
        public int capacity() {
            return capacity;
        }

        @Override
        public int weigh(@NotNull K key, @NotNull RecordId value) {
            return weigher.weigh(key, value);
        }

        @Override
        public void pendingHit() {
            pendingHits.increment();
        }

        @Override
        public void put(@NotNull K key, @NotNull RecordId value) {
            cache.put(key, value);
            loadCount.increment();
            weight.add(weigher.weigh(key, value));
        }

        @Override
        public RecordId get(@NotNull K key) {
            return cache.getIfPresent(key);
        }

        @Override
        public long size() {
            return cache.estimatedSize();
        }

        @Override
        public long estimateCurrentWeight() {
            return weight.sum();
        }

        @Override
        void cleanUp() {
            cache.cleanUp();
        }
    }
}
