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
package org.apache.jackrabbit.oak.plugins.document;

import java.io.File;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.jackrabbit.oak.plugins.document.memory.MemoryDocumentStore;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Tests cross-cache loading in {@link DocumentNodeStore}. */
public class DocumentCacheConcurrencyTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder(new File("target"));

    /** Verifies a node read does not wait for an in-flight children load. */
    @Test
    public void coldNodeReadCompletesDuringChildrenLoad() throws Exception {
        boolean previous = DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.get();
        try {
            for (boolean caffeine : new boolean[] {false, true}) {
                DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.set(caffeine);
                verifyNodeReadDuringChildrenLoad(false);
            }
        } finally {
            DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.set(previous);
        }
    }

    @Test
    public void nodeReadCompletesDuringChildrenLoadWithPersistentHit() throws Exception {
        boolean previous = DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.getAndSet(true);
        try {
            verifyNodeReadDuringChildrenLoad(true);
        } finally {
            DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.set(previous);
        }
    }

    @Test
    public void concurrentChildrenReadsShareOneBackendQuery() throws Exception {
        verifyConcurrentChildrenReads(new PausingDocumentStore());
    }

    @Test
    public void failedSharedChildrenLoadCanBeRetried() throws Exception {
        PausingDocumentStore documents = new PausingDocumentStore();
        documents.queryFailure = new DocumentStoreException("Test children query failure");
        verifyConcurrentChildrenReads(documents);
    }

    /** A fatal loader failure also reaches both readers and leaves the next load free to retry. */
    @Test
    public void sharedChildrenLoadErrorCanBeRetried() throws Exception {
        PausingDocumentStore documents = new PausingDocumentStore();
        documents.queryFailure = new AssertionError("Test children query error");
        verifyConcurrentChildrenReads(documents);
    }

    private void verifyConcurrentChildrenReads(PausingDocumentStore documents) throws Exception {
        boolean previous = DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.getAndSet(true);
        try {
            DocumentNodeStore store = new DocumentNodeStoreBuilder<>()
                    .setDocumentStore(documents)
                    .setAsyncDelay(0)
                    .setPersistentCache(null)
                    .build();
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                NodeBuilder root = store.getRoot().builder();
                root.child("a");
                store.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
                DocumentNodeState parent = store.getRoot();
                store.getNodeChildrenCache().invalidateAll();

                documents.pause = true;
                Future<DocumentNodeState.Children> first = executor.submit(() -> store.getChildren(parent, "", 10));
                Assert.assertTrue("First reader did not reach the backend", documents.entered.await(10, TimeUnit.SECONDS));

                CompletableFuture<Thread> secondReader = new CompletableFuture<>();
                Future<DocumentNodeState.Children> second = executor.submit(() -> {
                    secondReader.complete(Thread.currentThread());
                    return store.getChildren(parent, "", 10);
                });
                // Keep the first query paused until the other reader is waiting for a result.
                awaitBlockedInChildrenRead(secondReader.get(10, TimeUnit.SECONDS));
                documents.release.countDown();

                for (Future<DocumentNodeState.Children> read : List.of(first, second)) {
                    if (documents.queryFailure == null) {
                        Assert.assertEquals(List.of("a"), read.get(10, TimeUnit.SECONDS).children);
                    } else {
                        ExecutionException failure = Assert.assertThrows(ExecutionException.class,
                                () -> read.get(10, TimeUnit.SECONDS));
                        Assert.assertSame(documents.queryFailure, failure.getCause());
                    }
                }
                Assert.assertEquals("Concurrent readers queried the same children page twice", 1, documents.queryCount.get());
                int expectedQueriesAfterRetry = documents.queryFailure == null ? 1 : 2;
                documents.queryFailure = null;
                Assert.assertEquals(List.of("a"), store.getChildren(parent, "", 10).children);
                Assert.assertEquals("Only a failed load should need a new query", expectedQueriesAfterRetry,
                        documents.queryCount.get());
            } finally {
                documents.release.countDown();
                executor.shutdownNow();
                Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
                store.dispose();
            }
        } finally {
            DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.set(previous);
        }
    }

    private static void awaitBlockedInChildrenRead(Thread reader) {
        Awaitility.await("Second reader waiting while the first query is paused")
                .atMost(5, TimeUnit.SECONDS)
                .until(() -> {
                    Thread.State state = reader.getState();
                    return (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
                            || state == Thread.State.BLOCKED)
                            && Arrays.stream(reader.getStackTrace())
                                    .anyMatch(frame -> frame.getClassName().equals(DocumentNodeStore.class.getName())
                                            && frame.getMethodName().equals("getChildren"));
                });
    }

    private void verifyNodeReadDuringChildrenLoad(boolean persistentHit) throws Exception {
        PausingDocumentStore documents = new PausingDocumentStore();
        DocumentNodeStoreBuilder<?> builder = new DocumentNodeStoreBuilder<>()
                .setDocumentStore(documents)
                .setAsyncDelay(0)
                .setPersistentCache(temporaryFolder.newFolder().getAbsolutePath());
        DocumentNodeStore store = builder.build();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            NodeBuilder root = store.getRoot().builder();
            root.child("a");
            store.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
            DocumentNodeState parent = store.getRoot();
            store.getNodeCache().invalidateAll();
            store.getNodeChildrenCache().invalidateAll();
            documents.pause = true;
            Future<DocumentNodeState.Children> children = executor.submit(() -> store.getChildren(parent, "", 10));
            Assert.assertTrue("Children loader did not start",
                    documents.entered.await(10, TimeUnit.SECONDS));
            if (persistentHit) {
                // Publish the earlier children entry after the in-flight loader missed both cache tiers.
                persistChildren(store, parent);
            }
            Future<DocumentNodeState> node = executor.submit(() ->
                    store.getNode(Path.fromString("/a"), parent.getLastRevision()));
            Assert.assertNotNull("Node read must complete while children load is paused",
                    node.get(5, TimeUnit.SECONDS));
            documents.release.countDown();
            Assert.assertTrue(children.get(10, TimeUnit.SECONDS).children.contains("a"));
        } finally {
            // Stop the paused loader without entering the reverse dependency if the assertion fails.
            documents.abort = true;
            documents.release.countDown();
            executor.shutdownNow();
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
            store.dispose();
        }
    }

    @SuppressWarnings("unchecked")
    private static void persistChildren(DocumentNodeStore store, DocumentNodeState parent) throws Exception {
        Object childrenCache = store.getNodeChildrenCache();
        Field map = childrenCache.getClass().getDeclaredField("map");
        map.setAccessible(true);
        Map<NamePathRev, DocumentNodeState.Children> persistentChildren =
                (Map<NamePathRev, DocumentNodeState.Children>) map.get(childrenCache);
        DocumentNodeState.Children children = new DocumentNodeState.Children();
        children.children.add("a");
        persistentChildren.put(new NamePathRev("", parent.getPath(), parent.getLastRevision()), children);
    }

    private static final class PausingDocumentStore extends MemoryDocumentStore {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicInteger queryCount = new AtomicInteger();
        private Throwable queryFailure;
        private volatile boolean pause;
        private volatile boolean abort;

        @Override
        public <T extends Document> List<T> query(Collection<T> collection, String fromKey, String toKey, int limit) {
            if (pause && collection == Collection.NODES) {
                queryCount.incrementAndGet();
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting to release children loader");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Children loader interrupted", e);
                }
                if (abort) {
                    return Collections.emptyList();
                }
                if (queryFailure instanceof RuntimeException failure) {
                    throw failure;
                }
                if (queryFailure instanceof Error failure) {
                    throw failure;
                }
            }
            return super.query(collection, fromKey, toKey, limit);
        }
    }
}
