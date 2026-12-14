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

import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.jackrabbit.oak.api.Type.BINARY;
import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.EMPTY_NODE;
import static org.apache.jackrabbit.oak.segment.compaction.SegmentGCOptions.defaultGCOptions;
import static org.apache.jackrabbit.oak.segment.file.FileStoreBuilder.fileStoreBuilder;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.segment.file.FileStore;
import org.apache.jackrabbit.oak.segment.file.UnrecoverableArchiveException;
import org.apache.jackrabbit.oak.segment.file.tar.SegmentTarManager;
import org.apache.jackrabbit.oak.segment.file.tar.SegmentTarWriter;
import org.apache.jackrabbit.oak.segment.file.tar.TarPersistence;
import org.apache.jackrabbit.oak.segment.memory.MemoryStore;
import org.apache.jackrabbit.oak.segment.spi.monitor.FileStoreMonitor;
import org.apache.jackrabbit.oak.segment.spi.monitor.IOMonitor;
import org.apache.jackrabbit.oak.segment.spi.monitor.IOMonitorAdapter;
import org.apache.jackrabbit.oak.segment.spi.monitor.RemoteStoreMonitor;
import org.apache.jackrabbit.oak.segment.spi.persistence.GCGeneration;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Each test writes through one suspected source of forward references: a segment that references
 * a segment appended after it. The assertion states the invariant; tests that fail reproduce a source.
 */
class ForwardReferencesTest {

    @TempDir
    Path directory;

    private final ExecutorService first = newSingleThreadExecutor();

    private final ExecutorService second = newSingleThreadExecutor();

    @AfterEach
    void tearDown() {
        first.shutdownNow();
        second.shutdownNow();
    }

    @Test
    void alternatingCommitThreadsShareBufferByDefault() throws Exception {
        var store = new RecordingMemoryStore();
        var nodes = SegmentNodeStoreBuilders.builder(store).build();
        alternateCommits(nodes);
        store.getWriter().flush();
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    public void builderExceedingTheUpdateLimit() throws Exception {
        var store = new RecordingMemoryStore();
        var nodes = sharingCommitBuffer(() -> SegmentNodeStoreBuilders.builder(store).build());
        commit(nodes, root -> root.setChildNode("first"));
        first.submit(() -> {
            NodeBuilder root = nodes.getRoot().builder();
            NodeBuilder large = root.child("large");
            // Exceeds update.limit (10,000), so the builder writes its records on this thread.
            for (int i = 0; i <= 10_000; i++) {
                large.setProperty("p" + i, i);
            }
            return nodes.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
        }).get(30, SECONDS);
        store.getWriter().flush();
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void blobUploadedOnAnotherThread() throws Exception {
        var store = new RecordingMemoryStore();
        var nodes = SegmentNodeStoreBuilders.builder(store).build();
        byte[] bytes = new byte[100];
        new Random(42).nextBytes(bytes);
        var unrelated = second.submit(() -> ((DefaultSegmentWriter) store.getWriter()).writeBlock(bytes, 0, 1))
                .get(10, SECONDS).getSegmentId();
        assertFalse(store.written.contains(unrelated.asUUID()));
        SegmentBlob blob = (SegmentBlob) first.submit(() -> nodes.createBlob(new ByteArrayInputStream(bytes)))
                .get(10, SECONDS);
        assertEquals(List.of(), store.written);
        commit(nodes, root -> root.setProperty("binary", blob));
        assertEquals(List.of(), store.written);
        NodeBuilder rollover = nodes.getRoot().builder();
        rollover.setChildNode("rollover");
        nodes.merge(rollover, (before, after, info) -> {
            byte[] block = new byte[Segment.MAX_SEGMENT_SIZE / 2];
            try {
                var writer = (DefaultSegmentWriter) store.getWriter();
                writer.writeBlock(block, 0, block.length);
                writer.writeBlock(block, 0, block.length);
            } catch (IOException e) {
                throw new CommitFailedException("Segment", 1, "Could not force rollover", e);
            }
            return after;
        }, CommitInfo.EMPTY);
        var target = blob.getRecordId().getSegmentId().asUUID();
        assertEquals(target, store.written.get(0));
        assertFalse(store.written.contains(unrelated.asUUID()));
        assertEquals(List.of(), store.forwardReferences());
        store.getWriter().flush();
        assertTrue(store.written.stream().filter(id -> !id.equals(target)).anyMatch(id -> {
            Segment segment = store.getSegmentIdProvider().newSegmentId(id.getMostSignificantBits(),
                    id.getLeastSignificantBits()).getSegment();
            for (int i = 0; i < segment.getReferencedSegmentIdCount(); i++) {
                if (target.equals(segment.getReferencedSegmentId(i))) {
                    return true;
                }
            }
            return false;
        }));
        try (var stream = nodes.getRoot().getProperty("binary").getValue(BINARY).getNewStream()) {
            assertArrayEquals(bytes, stream.readAllBytes());
        }
    }

    @Test
    void explicitFlushAppendsDependencyFirstEvenWhenSuppliedLast() throws Exception {
        var store = new RecordingMemoryStore();
        var dependency = new SegmentBufferWriter(store.getSegmentIdProvider(), "dependency", GCGeneration.NULL);
        var dependent = new SegmentBufferWriter(store.getSegmentIdProvider(), "dependent", GCGeneration.NULL);
        RecordId target = dependency.prepare(RecordType.BLOCK, 1, List.of(), store);
        dependency.writeByte((byte) 1);
        RecordId source = dependent.prepare(RecordType.BLOCK, 0, List.of(target), store);
        dependent.writeRecordId(target);

        SegmentBufferWriterPool.flushInDependencyOrder(store, List.of(dependent, dependency));

        assertEquals(List.of(target.getSegmentId().asUUID(), source.getSegmentId().asUUID()), store.written);
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void writerPoolFlushOrdersDependentBuffers() throws Exception {
        var store = new RecordingMemoryStore();
        var writer = store.getWriter();
        var threads = new ArrayList<ExecutorService>();
        RecordId previous = null;
        try {
            for (int i = 0; i < 8; i++) {
                var thread = newSingleThreadExecutor();
                threads.add(thread);
                RecordId child = previous;
                int value = i;
                previous = thread.submit(() -> writer.writeNode(node(store, value, child))).get(10, SECONDS);
            }
        } finally {
            threads.forEach(ExecutorService::shutdownNow);
        }
        // Each of the eight buffers depends on the previous one.
        writer.flush();
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void successorCannotRollOverWhilePredecessorAppendIsPaused() throws Exception {
        var store = new RecordingMemoryStore();
        var writer = store.getWriter();
        RecordId child = first.submit(() -> writer.writeNode(node(store, 0, null))).get(10, SECONDS);
        var flusher = newSingleThreadExecutor(task -> new Thread(task, RecordingMemoryStore.PAUSED_APPEND));
        try {
            var flush = flusher.submit(() -> {
                writer.flush();
                return null;
            });
            assertTrue(store.appending.await(10, SECONDS));
            NodeBuilder large = EMPTY_NODE.builder();
            fillSegment(large);
            var started = new CountDownLatch(1);
            var successor = first.submit(() -> {
                started.countDown();
                writer.writeNode(node(store, 1, child));
                return writer.writeNode(large.getNodeState());
            });
            assertTrue(started.await(10, SECONDS));
            assertThrows(TimeoutException.class, () -> successor.get(100, MILLISECONDS));
            store.resume.countDown();
            flush.get(10, SECONDS);
            successor.get(10, SECONDS);
        } finally {
            store.resume.countDown();
            flusher.shutdownNow();
        }
        writer.flush();
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void threadSpecificRolloverAppendsDependencyFirst() throws Exception {
        var store = new RecordingMemoryStore();
        var pool = SegmentBufferWriterPool.factory(store.getSegmentIdProvider(), "c", () -> GCGeneration.NULL)
                .newPool(SegmentBufferWriterPool.PoolType.THREAD_SPECIFIC);
        byte[] block = new byte[Segment.MAX_SEGMENT_SIZE / 2];
        RecordId dependency = first.submit(() -> pool.writeRecord(GCGeneration.NULL,
                RecordWriters.newBlockWriter(block, 0, block.length), store, null)).get(10, SECONDS);
        RecordId dependent = pool.writeRecord(GCGeneration.NULL,
                RecordWriters.newListBucketWriter(List.of(dependency)), store, null);
        assertEquals(List.of(), store.written);

        pool.writeRecord(GCGeneration.NULL, RecordWriters.newBlockWriter(block, 0, block.length), store, null);
        pool.writeRecord(GCGeneration.NULL, RecordWriters.newBlockWriter(block, 0, block.length), store, null);

        assertEquals(List.of(dependency.getSegmentId().asUUID(), dependent.getSegmentId().asUUID()), store.written);
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void independentThreadSpecificRolloversCanAppendConcurrently() throws Exception {
        var store = new RecordingMemoryStore();
        var pool = SegmentBufferWriterPool.factory(store.getSegmentIdProvider(), "c", () -> GCGeneration.NULL)
                .newPool(SegmentBufferWriterPool.PoolType.THREAD_SPECIFIC);
        byte[] block = new byte[Segment.MAX_SEGMENT_SIZE / 2];
        var recordWriter = RecordWriters.newBlockWriter(block, 0, block.length);
        var pauser = newSingleThreadExecutor(task -> new Thread(task, RecordingMemoryStore.PAUSED_APPEND));
        try {
            var paused = pauser.submit(() -> {
                pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
                return pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
            });
            assertTrue(store.appending.await(10, SECONDS));
            first.submit(() -> {
                pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
                return pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
            }).get(5, SECONDS);
            assertEquals(1, store.written.size());
            store.resume.countDown();
            paused.get(10, SECONDS);
        } finally {
            store.resume.countDown();
            pauser.shutdownNow();
        }
        pool.flush(store);
        assertEquals(List.of(), store.forwardReferences());
    }

    @Test
    void terminalRolloverCannotJournalAnUnwrittenHead() throws Exception {
        File folder = directory.toFile();
        var persistence = new TarPersistence(folder) {
            @Override
            public SegmentTarManager createArchiveManager(boolean mapping, boolean offHeap, IOMonitor io,
                    FileStoreMonitor files, RemoteStoreMonitor remote) {
                return new SegmentTarManager(folder, files, io, mapping, offHeap) {
                    @Override
                    public SegmentTarWriter create(String name) {
                        return new SegmentTarWriter(new File(folder, name), files, io) {
                            @Override
                            public void writeGraph(byte[] data) throws IOException {
                                throw new IOException("Cannot close archive");
                            }
                        };
                    }
                };
            }
        };
        Path journal = directory.resolve("journal.log");
        String durableJournal;
        try (FileStore store = fileStoreBuilder(folder).withMaxFileSize(1)
                .withCustomPersistence(persistence).build()) {
            store.flush();
            durableJournal = Files.readString(journal);
            byte[] filler = new byte[960 * 1024];
            store.writeSegment(store.getSegmentIdProvider().newBulkSegmentId(), filler, 0, filler.length);

            var nodes = SegmentNodeStoreBuilders.builder(store).build();
            commit(nodes, root -> root.setProperty("buffered", true));
            assertFalse(store.containsSegment(store.getHead().getRecordId().getSegmentId()));

            var writer = (DefaultSegmentWriter) store.getWriter();
            var rollover = first.submit(() -> {
                byte[] block = new byte[Segment.MAX_SEGMENT_SIZE / 2];
                writer.writeBlock(block, 0, block.length);
                assertThrows(UnrecoverableArchiveException.class, () -> writer.writeBlock(block, 0, block.length));
                return null;
            });
            rollover.get(10, SECONDS);

            assertThrows(UnrecoverableArchiveException.class, store::flush);
            assertEquals(durableJournal, Files.readString(journal));
            assertThrows(UnrecoverableArchiveException.class, () ->
                    store.writeSegment(store.getSegmentIdProvider().newBulkSegmentId(), filler, 0, filler.length));
        }
        assertEquals(durableJournal, Files.readString(journal));
    }

    @Test
    void independentGlobalRolloverDoesNotBlockBufferedWrites() throws Exception {
        var store = new RecordingMemoryStore();
        var pool = SegmentBufferWriterPool.factory(store.getSegmentIdProvider(), "global", () -> GCGeneration.NULL)
                .newPool(SegmentBufferWriterPool.PoolType.GLOBAL);
        byte[] block = new byte[Segment.MAX_SEGMENT_SIZE / 2];
        var recordWriter = RecordWriters.newBlockWriter(block, 0, block.length);
        var pauser = newSingleThreadExecutor(task -> new Thread(task, RecordingMemoryStore.PAUSED_APPEND));
        try {
            var paused = pauser.submit(() -> {
                pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
                return pool.writeRecord(GCGeneration.NULL, recordWriter, store, null);
            });
            assertTrue(store.appending.await(10, SECONDS));
            first.submit(() -> pool.writeRecord(GCGeneration.NULL, recordWriter, store, null)).get(5, SECONDS);
            assertEquals(List.of(), store.written);
            store.resume.countDown();
            paused.get(10, SECONDS);
        } finally {
            store.resume.countDown();
            pauser.shutdownNow();
        }
    }

    @Test
    void recoverableFlushFailureRetriesRemainingDependenciesInOrder() throws Exception {
        var store = new RecordingMemoryStore();
        var writer = store.getWriter();
        RecordId head = first.submit(() -> writer.writeNode(node(store, 0, null))).get(10, SECONDS);
        RecordId middle = second.submit(() -> writer.writeNode(node(store, 1, head))).get(10, SECONDS);
        RecordId tail = writer.writeNode(node(store, 2, middle));
        UUID firstId = head.getSegmentId().asUUID();
        UUID middleId = middle.getSegmentId().asUUID();
        UUID lastId = tail.getSegmentId().asUUID();

        store.failAppend = middleId;
        assertThrows(IOException.class, writer::flush);
        assertEquals(List.of(firstId), store.written);

        writer.flush();
        assertEquals(List.of(firstId, middleId, lastId), store.written);
    }

    @RepeatedTest(4)
    void parallelCompaction() throws Exception {
        List<UUID> written = Collections.synchronizedList(new ArrayList<>());
        try (FileStore store = fileStoreBuilder(directory.toFile())
                .withGCOptions(defaultGCOptions().setConcurrency(4))
                .withIOMonitor(new IOMonitorAdapter() {
                    @Override
                    public void beforeSegmentWrite(File file, long msb, long lsb, int length) {
                        written.add(new UUID(msb, lsb));
                    }
                })
                .build()) {
            var nodes = SegmentNodeStoreBuilders.builder(store).build();
            commit(nodes, root -> {
                for (int i = 0; i < 8; i++) {
                    NodeBuilder parent = root.child("c" + i);
                    for (int j = 0; j < 2_000; j++) {
                        parent.child("n" + j).setProperty("p", i + "/" + j);
                    }
                }
            });
            store.flush();
            written.clear();
            assertTrue(store.compactFull());
            store.flush();
            assertEquals(List.of(), forwardReferences(written, store.getSegmentIdProvider()));
        }
    }

    // Each commit keeps the children added by the commits on the other thread, so the buffers reference each other.
    private void alternateCommits(SegmentNodeStore nodes) throws Exception {
        for (int i = 0; i < 4; i++) {
            int value = i;
            (i % 2 == 0 ? first : second).submit(() -> {
                commit(nodes, root -> root.setChildNode("c" + value));
                return null;
            }).get(10, SECONDS);
        }
    }

    private static SegmentNodeStore sharingCommitBuffer(Supplier<SegmentNodeStore> build) {
        String property = "oak.segmentNodeStore.shareCommitBuffer";
        String previous = System.setProperty(property, "true");
        try {
            return build.get();
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    private static void commit(SegmentNodeStore nodes, Consumer<NodeBuilder> change) throws CommitFailedException {
        NodeBuilder root = nodes.getRoot().builder();
        change.accept(root);
        nodes.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
    }

    private static NodeState node(MemoryStore store, int value, RecordId child) {
        NodeBuilder builder = EMPTY_NODE.builder();
        builder.setProperty("p", value);
        if (child != null) {
            builder.setChildNode("child", new SegmentNodeState(store.getReader(), store.getWriter(), null, child));
        }
        return builder.getNodeState();
    }

    // More than one segment (256 KiB) of distinct inline strings.
    private static void fillSegment(NodeBuilder builder) {
        String value = "x".repeat(1_000);
        for (int i = 0; i < 300; i++) {
            builder.setProperty("p" + i, value + i);
        }
    }

    private static List<String> forwardReferences(List<UUID> order, SegmentIdProvider ids) {
        Map<UUID, Integer> positions = new HashMap<>();
        synchronized (order) {
            order.forEach(id -> positions.putIfAbsent(id, positions.size()));
        }
        List<String> forward = new ArrayList<>();
        positions.forEach((id, position) -> {
            SegmentId segmentId = ids.newSegmentId(id.getMostSignificantBits(), id.getLeastSignificantBits());
            if (segmentId.isDataSegmentId()) {
                Segment segment = segmentId.getSegment();
                for (int i = 0; i < segment.getReferencedSegmentIdCount(); i++) {
                    UUID target = segment.getReferencedSegmentId(i);
                    if (positions.getOrDefault(target, -1) > position) {
                        forward.add(segment.getSegmentInfo() + " -> " + ids.newSegmentId(target.getMostSignificantBits(), target.getLeastSignificantBits()).getSegment().getSegmentInfo());
                    }
                }
            }
        });
        return forward;
    }

    private static class RecordingMemoryStore extends MemoryStore {

        static final String PAUSED_APPEND = "paused-append";

        // Null while the superclass constructor writes the initial segment.
        final List<UUID> written = Collections.synchronizedList(new ArrayList<>());

        final CountDownLatch appending = new CountDownLatch(1);

        final CountDownLatch resume = new CountDownLatch(1);

        UUID failAppend;

        RecordingMemoryStore() throws IOException {
        }

        @Override
        public void writeSegment(SegmentId id, byte[] data, int offset, int length) throws IOException {
            if (Thread.currentThread().getName().equals(PAUSED_APPEND)) {
                appending.countDown();
                try {
                    assertTrue(resume.await(10, SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
            if (id.asUUID().equals(failAppend)) {
                failAppend = null;
                throw new IOException("Injected append failure");
            }
            super.writeSegment(id, data, offset, length);
            if (written != null) {
                written.add(id.asUUID());
            }
        }

        List<String> forwardReferences() {
            return ForwardReferencesTest.forwardReferences(written, getSegmentIdProvider());
        }
    }
}
