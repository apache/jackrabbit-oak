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

import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/** Publishes deduplication entries to the shared caches only after a successful segment write. */
final class PendingSegmentTracker {

    // Entries staged across all buffers, per record type, as a share of the published capacity.
    private static final int STAGING_PERCENT = 25;
    private static final int MIN_STAGED = 8;
    private static final int MAX_STAGED = 4096;

    // Estimated heap weight staged across all buffers, per record type.
    private static final long MAX_STAGED_WEIGHT = 4L << 20; // 4 MiB

    enum Kind { STRING, TEMPLATE, NODE }

    private record Key(Kind kind, Object value) { }

    private record Entry<K>(int generation, Object token, Cache<K, RecordId> cache, K key, RecordId id,
            @Nullable Byte cost, int weight) {
        void publish() {
            if (cost == null) {
                cache.put(key, id);
            } else {
                cache.put(key, id, cost);
            }
        }
    }

    static final class SegmentWrites {
        private final SegmentId id;
        private Staging staging;

        private SegmentWrites(SegmentId id) {
            this.id = id;
        }
    }

    /**
     * A buffer's staged entries. Held strongly until released, so that a buffer dropped
     * without publishing (e.g. after a failed flush in the global pool) is enqueued once
     * collected and returns its entries to the budget.
     */
    private static final class Staging extends WeakReference<SegmentWrites> {
        private final int generation;

        // Mutations hold the tracker monitor; pending lookups need not take it.
        private final Map<Key, Entry<?>> entries = new ConcurrentHashMap<>();
        private boolean released;

        private Staging(SegmentWrites writes, int generation, ReferenceQueue<SegmentWrites> queue) {
            super(writes, queue);
            this.generation = generation;
        }
    }

    // A released value still marks the segment as unwritten while any late put can hold its ID.
    private final Map<SegmentId, Staging> pending = new WeakHashMap<>();
    private final Set<Staging> live = new HashSet<>();
    private final ReferenceQueue<SegmentWrites> abandoned = new ReferenceQueue<>();

    // Buffers staging each key, so that the first accepted write wins and later ones stay isolated.
    // Lists are immutable, so they can be iterated while entries are unstaged.
    private final Map<Key, List<Staging>> stagers = new HashMap<>();

    private final int[] stagedCount = new int[Kind.values().length];
    private final long[] stagedWeight = new long[Kind.values().length];

    // One identity token per use of a generation number: a retry after eviction gets a new
    // token, so wrappers of the evicted attempt stay invalid. Removed under this monitor.
    private final Map<Integer, Object> tokens = new ConcurrentHashMap<>();

    // Generations being purged: wrappers created meanwhile could capture stale published caches.
    private final List<IntPredicate> evicting = new CopyOnWriteArrayList<>();

    // shortcut: probe only the last opened buffer on this thread; resolve through the
    // write handler if interleaved buffers make these misses significant.
    private final ThreadLocal<WeakReference<SegmentWrites>> recent = new ThreadLocal<>();

    synchronized SegmentWrites segmentOpened(@NotNull SegmentId id, int generation) {
        drainAbandoned();
        SegmentWrites writes = new SegmentWrites(id);
        writes.staging = new Staging(writes, generation, abandoned);
        live.add(writes.staging);
        pending.put(id, writes.staging);

        // A strong hint would retain staged entries and their caches for the thread's lifetime.
        recent.set(new WeakReference<>(writes));
        return writes;
    }

    synchronized void segmentWritten(@NotNull SegmentWrites writes) {
        pending.remove(writes.id);
        if (recentWrites() == writes) {
            recent.remove();
        }
        Staging staging = writes.staging;
        try {
            for (Map.Entry<Key, Entry<?>> staged : staging.entries.entrySet()) {
                Key key = staged.getKey();
                Entry<?> entry = staged.getValue();
                unstage(staging, key);
                if (isCurrent(entry.generation(), entry.token())) {
                    entry.publish();
                    for (Staging other : stagers.getOrDefault(key, List.of())) {
                        if (other.generation == staging.generation) {
                            unstage(other, key);
                        }
                    }
                }
            }
        } finally {
            release(staging);
        }
    }

    static int stagingBudget(int capacity) {
        return (int) Math.max(MIN_STAGED, Math.min(MAX_STAGED, (long) capacity * STAGING_PERCENT / 100));
    }

    synchronized int staged(Kind kind) {
        drainAbandoned();
        return stagedCount[kind.ordinal()];
    }

    synchronized long stagedWeight(Kind kind) {
        drainAbandoned();
        return stagedWeight[kind.ordinal()];
    }

    private void stage(Staging staging, Key key, Entry<?> entry) {
        Entry<?> old = staging.entries.put(key, entry);
        int kind = key.kind().ordinal();
        stagedWeight[kind] += entry.weight() - (old == null ? 0 : old.weight());
        if (old == null) {
            stagedCount[kind]++;
            stagers.merge(key, List.of(staging), (a, b) -> {
                List<Staging> both = new ArrayList<>(a);
                both.addAll(b);
                return List.copyOf(both);
            });
        }
    }

    private void unstage(Staging staging, Key key) {
        Entry<?> old = staging.entries.remove(key);
        if (old != null) {
            int kind = key.kind().ordinal();
            stagedCount[kind]--;
            stagedWeight[kind] -= old.weight();
            stagers.computeIfPresent(key, (k, list) -> {
                if (list.size() == 1) {
                    return list.get(0) == staging ? null : list;
                }
                List<Staging> rest = new ArrayList<>(list);
                rest.remove(staging);
                return List.copyOf(rest);
            });
        }
    }

    private void release(Staging staging) {
        if (live.remove(staging)) {
            staging.released = true;
            for (Key key : List.copyOf(staging.entries.keySet())) {
                unstage(staging, key);
            }
        }
    }

    private void drainAbandoned() {
        for (Reference<? extends SegmentWrites> ref; (ref = abandoned.poll()) != null; ) {
            release((Staging) ref);
        }
    }

    /**
     * Publication checks the token under this monitor, so retiring it here first lets
     * the purge run without blocking writers.
     */
    void evict(@NotNull IntPredicate matches, @NotNull Runnable purgePublished) {
        evicting.add(matches);
        try {
            retire(matches);
            purgePublished.run();
        } finally {
            evicting.remove(matches);
        }
    }

    private synchronized void retire(IntPredicate matches) {
        tokens.keySet().removeIf(matches::test);
        for (Staging staging : List.copyOf(live)) {
            if (matches.test(staging.generation)) {
                // Conservative: the buffer caches nothing more, losing only dedup hits until replaced.
                release(staging);
            }
        }
    }

    private boolean isCurrent(int generation, Object token) {
        return tokens.get(generation) == token;
    }

    private synchronized void put(Key key, Entry<?> entry, int budget) {
        if (!isCurrent(entry.generation(), entry.token())) {
            return;
        }
        drainAbandoned();
        Staging staging = pending.get(entry.id().getSegmentId());
        if (staging == null) {
            entry.publish();
            return;
        }
        int kind = key.kind().ordinal();
        Entry<?> previous = staging.entries.get(key);
        long addedWeight = (long) entry.weight() - (previous == null ? 0 : previous.weight());

        // When the budget is full, skip caching; never publish an unwritten record.
        if (!staging.released && (previous != null || stagedCount[kind] < budget)
                && stagedWeight[kind] + addedWeight <= MAX_STAGED_WEIGHT) {
            stage(staging, key, entry);
        }
    }

    @Nullable
    private RecordId get(SegmentWrites writes, Key key) {
        Entry<?> entry = writes.staging.entries.get(key);
        return entry == null ? null : entry.id();
    }

    @Nullable
    private SegmentWrites recentWrites() {
        WeakReference<SegmentWrites> reference = recent.get();
        SegmentWrites writes = reference == null ? null : reference.get();
        if (writes == null) {
            recent.remove();
        }
        return writes;
    }

    private Object tokenDuringEviction(int generation, Object current) {
        if (!evicting.isEmpty()) {
            for (IntPredicate matches : evicting) {
                if (matches.test(generation)) {
                    return new Object();
                }
            }
        }
        return current;
    }

    <K> Cache<K, RecordId> stagingCache(int generation, Supplier<Cache<K, RecordId>> factory,
            Kind kind, Predicate<SegmentId> canReusePending) {
        // Take the token before the cache: a token older than an eviction is retired by it.
        Object current = tokens.computeIfAbsent(generation, ignored -> new Object());
        Cache<K, RecordId> published = factory.get();
        if (published instanceof RecordCache<?> records && !records.isEnabled()) {
            return published;
        }
        int limit = stagingBudget(published.capacity());

        // A token never registered is never current.
        Object token = tokenDuringEviction(generation, current);
        return new Cache<>() {
            @Override
            public void put(@NotNull K key, @NotNull RecordId id) {
                PendingSegmentTracker.this.put(new Key(kind, key), new Entry<>(generation, token, published, key, id, null, published.weigh(key, id)), limit);
            }

            @Override
            public void put(@NotNull K key, @NotNull RecordId id, byte cost) {
                PendingSegmentTracker.this.put(new Key(kind, key), new Entry<>(generation, token, published, key, id, cost, published.weigh(key, id)), limit);
            }

            @Override
            @Nullable
            public RecordId get(@NotNull K key) {
                if (!isCurrent(generation, token)) {
                    return null;
                }
                RecordId id = published.get(key);
                if (id != null) {
                    return id;
                }
                SegmentWrites writes = recentWrites();
                if (writes != null && canReusePending.test(writes.id)) {
                    id = PendingSegmentTracker.this.get(writes, new Key(kind, key));
                    if (id != null) {
                        published.pendingHit();
                    }
                }
                return id;
            }
        };
    }
}
