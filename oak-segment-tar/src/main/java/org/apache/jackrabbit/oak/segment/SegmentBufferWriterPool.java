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

import static java.lang.Thread.currentThread;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

import org.apache.jackrabbit.oak.segment.file.UnrecoverableArchiveException;
import org.apache.jackrabbit.oak.segment.scheduler.LockBasedScheduler;
import org.apache.jackrabbit.oak.segment.spi.persistence.GCGeneration;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * This {@link WriteOperationHandler} uses a pool of {@link SegmentBufferWriter}s,
 * which it passes to its {@link #execute(GCGeneration, WriteOperation) execute} method.
 * <p>
 * Instances of this class are thread safe.
 */
public abstract class SegmentBufferWriterPool implements WriteOperationHandler {
    @NotNull
    private final SegmentIdProvider idProvider;

    @NotNull
    private final Supplier<GCGeneration> gcGeneration;

    @NotNull
    private final String wid;

    private final AtomicInteger nextWriterId = new AtomicInteger();

    private SegmentBufferWriterPool(
            @NotNull SegmentIdProvider idProvider,
            @NotNull String wid,
            @NotNull Supplier<GCGeneration> gcGeneration) {
        this.idProvider = requireNonNull(idProvider);
        this.wid = requireNonNull(wid);
        this.gcGeneration = requireNonNull(gcGeneration);
    }

    public enum PoolType {
        GLOBAL,
        THREAD_SPECIFIC;
    }

    public static class SegmentBufferWriterPoolFactory {
        @NotNull
        private final SegmentIdProvider idProvider;
        @NotNull
        private final String wid;
        @NotNull
        private final Supplier<GCGeneration> gcGeneration;

        private SegmentBufferWriterPoolFactory(
                @NotNull SegmentIdProvider idProvider,
                @NotNull String wid,
                @NotNull Supplier<GCGeneration> gcGeneration) {
            this.idProvider = requireNonNull(idProvider);
            this.wid = requireNonNull(wid);
            this.gcGeneration = requireNonNull(gcGeneration);
        }

        @NotNull
        public SegmentBufferWriterPool newPool(@NotNull SegmentBufferWriterPool.PoolType poolType) {
            switch (poolType) {
                case GLOBAL:
                    return new GlobalSegmentBufferWriterPool(idProvider, wid, gcGeneration);
                case THREAD_SPECIFIC:
                    return new ThreadSpecificSegmentBufferWriterPool(idProvider, wid, gcGeneration);
                default:
                    throw new IllegalArgumentException("Unknown writer pool type.");
            }
        }
    }

    public static SegmentBufferWriterPoolFactory factory(
            @NotNull SegmentIdProvider idProvider,
            @NotNull String wid,
            @NotNull Supplier<GCGeneration> gcGeneration) {
        return new SegmentBufferWriterPoolFactory(idProvider, wid, gcGeneration);
    }

    private static final boolean ORDER_FLUSH = Boolean.parseBoolean(
            System.getProperty("oak.segmentNodeStore.orderWriterPoolFlush", "true"));

    static void flushInDependencyOrder(SegmentStore store, Collection<SegmentBufferWriter> writers)
            throws IOException {
        flushInDependencyOrder(store, writers, null);
    }

    private static void flushInDependencyOrder(SegmentStore store, Collection<SegmentBufferWriter> writers,
                                                @Nullable SegmentId root) throws IOException {
        Map<SegmentId, SegmentBufferWriter> pending = new HashMap<>();
        for (SegmentBufferWriter writer : writers) {
            SegmentId id = writer.pendingSegmentId();
            if (id != null) {
                pending.put(id, writer);
            }
        }
        if (root != null) {
            SegmentBufferWriter rootWriter = pending.remove(root);
            if (rootWriter != null) {
                flushDependenciesFirst(store, rootWriter, pending);
            }
            return;
        }
        for (SegmentBufferWriter writer : writers) {
            if (pending.remove(writer.pendingSegmentId()) != null) {
                flushDependenciesFirst(store, writer, pending);
            }
        }
    }

    private static void flushDependenciesFirst(SegmentStore store, SegmentBufferWriter writer,
                                               Map<SegmentId, SegmentBufferWriter> pending) throws IOException {
        record Frame(SegmentBufferWriter writer, Iterator<SegmentId> dependencies) { }
        Deque<Frame> stack = new ArrayDeque<>();
        stack.push(new Frame(writer, writer.pendingSegmentReferences().iterator()));
        while (!stack.isEmpty()) {
            Frame frame = stack.peek();
            if (!frame.dependencies().hasNext()) {
                stack.pop().writer().flush(store);
            } else {
                // An absent entry is outside this batch or already visited, including cycle back edges.
                SegmentBufferWriter dependency = pending.remove(frame.dependencies().next());
                if (dependency != null) {
                    stack.push(new Frame(dependency, dependency.pendingSegmentReferences().iterator()));
                }
            }
        }
    }

    private static void flushBatch(SegmentStore store, Collection<SegmentBufferWriter> writers) throws IOException {
        if (ORDER_FLUSH) {
            flushInDependencyOrder(store, writers);
        } else {
            for (SegmentBufferWriter writer : writers) {
                writer.flush(store);
            }
        }
    }

    private static class ThreadSpecificSegmentBufferWriterPool extends SegmentBufferWriterPool {
        /**
         * Read write lock protecting the state of this pool. Multiple threads can access their writers in parallel,
         * acquiring the read lock. The writer lock is needed for the flush operation since it requires none
         * of the writers to be in use.
         */
        private final ReadWriteLock lock = new ReentrantReadWriteLock(true);

        /**
         * Pool of writers. Every thread is assigned a unique writer per GC generation, therefore only requiring
         * a concurrent map to synchronize access to them.
         */
        private final ConcurrentMap<Object, SegmentBufferWriter> writers = new ConcurrentHashMap<>();

        public ThreadSpecificSegmentBufferWriterPool(
                @NotNull SegmentIdProvider idProvider,
                @NotNull String wid,
                @NotNull Supplier<GCGeneration> gcGeneration) {
            super(idProvider, wid, gcGeneration);
        }

        @NotNull
        @Override
        public RecordId execute(@NotNull GCGeneration gcGeneration,
                                @NotNull WriteOperation writeOperation)
                throws IOException {
            lock.readLock().lock();
            try {
                SegmentBufferWriter writer = getWriter(currentThread().getId(), gcGeneration);
                return writeOperation.execute(writer);
            } finally {
                lock.readLock().unlock();
            }
        }

        @Override
        RecordId writeRecord(GCGeneration generation, RecordWriters.RecordWriter recordWriter, SegmentStore store,
                         @Nullable PendingSegmentTracker pending) throws IOException {
            long threadId = currentThread().getId();
            lock.readLock().lock();
            try {
                SegmentBufferWriter writer = getWriter(threadId, generation);
                writer.trackPendingSegments(pending);
                if (!ORDER_FLUSH) {
                    return recordWriter.write(writer, store);
                }
                RecordId id = recordWriter.tryWrite(writer, store);
                if (id != null) {
                    return id;
                }
                if (!referencesOtherBuffer(writer, writers.values())) {
                    return recordWriter.write(writer, store);
                }
            } finally {
                lock.readLock().unlock();
            }

            lock.writeLock().lock();
            try {
                SegmentBufferWriter writer = getWriter(threadId, generation);
                writer.trackPendingSegments(pending);
                return writeAfterRollover(recordWriter, store, writer, writers::values);
            } finally {
                lock.writeLock().unlock();
            }
        }

        @Override
        public void flush(@NotNull SegmentStore store) throws IOException {
            lock.writeLock().lock();
            try {
                flushBatch(store, writers.values());
                writers.clear();
            } finally {
                lock.writeLock().unlock();
            }
        }

        @Override
        public boolean canReferenceInFlightSegment(@NotNull SegmentId id, @NotNull GCGeneration generation) {
            // Flush appends a segment before replacing it or removing its writer,
            // so a stale match still references a segment that precedes subsequent writes.
            SegmentBufferWriter writer = writers.get(new SimpleImmutableEntry<>(currentThread().getId(), generation));
            return writer != null && writer.canReferenceInFlightSegment(id, generation);
        }

        @NotNull
        private SegmentBufferWriter getWriter(long threadId, @NotNull GCGeneration gcGeneration) {
            SimpleImmutableEntry<?,?> key = new SimpleImmutableEntry<>(threadId, gcGeneration);
            return writers.computeIfAbsent(key, f -> newWriter(gcGeneration));
        }
    }

    abstract RecordId writeRecord(GCGeneration generation, RecordWriters.RecordWriter recordWriter, SegmentStore store,
                         @Nullable PendingSegmentTracker pending) throws IOException;

    private static boolean referencesOtherBuffer(SegmentBufferWriter writer, Collection<SegmentBufferWriter> writers) {
        for (SegmentBufferWriter other : writers) {
            if (writer != other && writer.referencesOpenSegmentOf(other)) {
                return true;
            }
        }
        return false;
    }

    private static RecordId writeAfterRollover(RecordWriters.RecordWriter recordWriter, SegmentStore store,
                                               SegmentBufferWriter writer,
                                               Supplier<Collection<SegmentBufferWriter>> writers) throws IOException {
        // Another flush may have made room while this writer waited for the exclusive lock.
        RecordId id = recordWriter.tryWrite(writer, store);
        if (id != null) {
            return id;
        }
        flushInDependencyOrder(store, writers.get(), writer.pendingSegmentId());
        return recordWriter.write(writer, store);
    }

    private static class GlobalSegmentBufferWriterPool extends SegmentBufferWriterPool {
        // A successor must not roll over while its predecessor is being appended.
        private final ReadWriteLock flushLock = new ReentrantReadWriteLock(true);

        private final ConcurrentMap<Object, SegmentBufferWriter> writers = new ConcurrentHashMap<>();

        public GlobalSegmentBufferWriterPool(
                @NotNull SegmentIdProvider idProvider,
                @NotNull String wid,
                @NotNull Supplier<GCGeneration> gcGeneration) {
            super(idProvider, wid, gcGeneration);
        }

        @NotNull
        @Override
        public RecordId execute(@NotNull GCGeneration gcGeneration, @NotNull WriteOperation writeOperation)
                throws IOException {
            return requireNonNull(executeLocked(gcGeneration, writeOperation::execute));
        }

        private interface BufferOperation {
            @Nullable RecordId execute(SegmentBufferWriter writer) throws IOException;
        }

        @Nullable
        private RecordId executeLocked(GCGeneration gcGeneration, BufferOperation writeOperation)
                throws IOException {
            flushLock.readLock().lock();
            try {
                Object scope = LockBasedScheduler.getWriteScope();
                // The scheduler semaphore serializes access to a commit-scoped buffer.
                var key = new SimpleImmutableEntry<>(scope == null ? currentThread() : scope, gcGeneration);
                return writeOperation.execute(writers.computeIfAbsent(key, k -> newWriter(gcGeneration)));
            } finally {
                flushLock.readLock().unlock();
            }
        }

        @Override
        RecordId writeRecord(GCGeneration generation, RecordWriters.RecordWriter recordWriter, SegmentStore store,
                         @Nullable PendingSegmentTracker pending) throws IOException {
            if (!ORDER_FLUSH) {
                return requireNonNull(executeLocked(generation, writer -> {
                    writer.trackPendingSegments(pending);
                    return recordWriter.write(writer, store);
                }));
            }
            RecordId id = executeLocked(generation, writer -> {
                writer.trackPendingSegments(pending);
                RecordId result = recordWriter.tryWrite(writer, store);
                if (result == null && !referencesOtherBuffer(writer, writers.values())) {
                    return recordWriter.write(writer, store);
                }
                return result;
            });
            if (id != null) {
                return id;
            }
            flushLock.writeLock().lock();
            try {
                return requireNonNull(executeLocked(generation, writer -> {
                    writer.trackPendingSegments(pending);
                    return writeAfterRollover(recordWriter, store, writer, writers::values);
                }));
            } catch (UnrecoverableArchiveException e) {
                writers.clear();
                throw e;
            } finally {
                flushLock.writeLock().unlock();
            }
        }

        @Override
        public void flush(@NotNull SegmentStore store) throws IOException {
            try {
                flushLock.writeLock().lockInterruptibly();
            } catch (InterruptedException e) {
                currentThread().interrupt();
                var interrupted = new InterruptedIOException("Interrupted while waiting to flush segment buffers");
                interrupted.initCause(e);
                throw interrupted;
            }
            try {
                try {
                    flushBatch(store, writers.values());
                } catch (UnrecoverableArchiveException e) {
                    // Shutdown must not retry writes against the closed archive.
                    writers.clear();
                    throw e;
                }
                writers.clear();
            } finally {
                flushLock.writeLock().unlock();
            }
        }
    }

    @NotNull
    @Override
    public GCGeneration getGCGeneration() {
        return gcGeneration.get();
    }

    @NotNull
    protected SegmentBufferWriter newWriter(@NotNull GCGeneration gcGeneration) {
        return new SegmentBufferWriter(idProvider, getWriterId(), gcGeneration);
    }

    @NotNull
    protected String getWriterId() {
        int writerId = nextWriterId.getAndIncrement() % 10_000;
        // Manual padding seems to be fastest here
        if (writerId < 10) {
            return wid + ".000" + writerId;
        } else if (writerId < 100) {
            return wid + ".00" + writerId;
        } else if (writerId < 1000) {
            return wid + ".0" + writerId;
        } else {
            return wid + "." + writerId;
        }
    }
}
