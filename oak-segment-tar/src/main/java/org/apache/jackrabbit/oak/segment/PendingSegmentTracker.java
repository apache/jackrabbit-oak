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

import java.lang.ref.WeakReference;
import java.util.HashMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.IntPredicate;
import java.util.function.Predicate;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/** Publishes deduplication entries to the shared caches only after a successful segment write. */
final class PendingSegmentTracker {

    enum Kind { STRING, TEMPLATE, NODE }

    private record Key(Kind kind, Object value) { }

    private record Entry<K>(Cache<K, RecordId> cache, K key, RecordId id, @Nullable Byte cost) {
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
        private final int generation;
        private Map<Key, Entry<?>> entries = new HashMap<>();

        private SegmentWrites(SegmentId id, int generation) {
            this.id = id;
            this.generation = generation;
        }
    }

    // Only the buffer owns its staged entries (at most one per cached record). A cleared
    // value still marks the segment as unwritten while any late put can hold its ID.
    private final Map<SegmentId, WeakReference<SegmentWrites>> pending = new WeakHashMap<>();
    // shortcut: probe only the last opened buffer on this thread; resolve through the
    // write handler if interleaved buffers make these misses significant.
    private final ThreadLocal<WeakReference<SegmentWrites>> recent = new ThreadLocal<>();

    synchronized SegmentWrites segmentOpened(@NotNull SegmentId id, int generation) {
        SegmentWrites writes = new SegmentWrites(id, generation);
        WeakReference<SegmentWrites> reference = new WeakReference<>(writes);
        pending.put(id, reference);
        recent.set(reference);
        return writes;
    }

    void segmentWritten(@NotNull SegmentWrites writes) {
        Map<Key, Entry<?>> entries;
        synchronized (this) {
            pending.remove(writes.id);
            entries = writes.entries;
            writes.entries = Map.of();
        }
        if (recentWrites() == writes) {
            recent.remove();
        }
        for (Entry<?> entry : entries.values()) {
            entry.publish();
        }
    }

    synchronized void evict(@NotNull IntPredicate generations) {
        for (WeakReference<SegmentWrites> reference : pending.values()) {
            SegmentWrites writes = reference.get();
            if (writes != null && generations.test(writes.generation)) {
                writes.entries.clear();
            }
        }
    }

    private void put(Key key, Entry<?> entry) {
        if (!stage(key, entry)) {
            entry.publish();
        }
    }

    private synchronized boolean stage(Key key, Entry<?> entry) {
        WeakReference<SegmentWrites> reference = pending.get(entry.id().getSegmentId());
        if (reference == null) {
            return false;
        }
        SegmentWrites writes = reference.get();
        if (writes != null) {
            writes.entries.put(key, entry);
        }
        return true;
    }

    @Nullable
    private synchronized RecordId get(SegmentWrites writes, Key key) {
        Entry<?> entry = writes.entries.get(key);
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

    <K> Cache<K, RecordId> stagingCache(@NotNull Cache<K, RecordId> published, @NotNull Kind kind,
                                       @NotNull Predicate<SegmentId> canReusePending) {
        return new Cache<>() {
            @Override
            public void put(@NotNull K key, @NotNull RecordId id) {
                PendingSegmentTracker.this.put(new Key(kind, key), new Entry<>(published, key, id, null));
            }

            @Override
            public void put(@NotNull K key, @NotNull RecordId id, byte cost) {
                PendingSegmentTracker.this.put(new Key(kind, key), new Entry<>(published, key, id, cost));
            }

            @Override
            @Nullable
            public RecordId get(@NotNull K key) {
                RecordId id = published.get(key);
                if (id != null) {
                    return id;
                }
                SegmentWrites writes = recentWrites();
                return writes != null && canReusePending.test(writes.id)
                        ? PendingSegmentTracker.this.get(writes, new Key(kind, key)) : null;
            }
        };
    }
}
