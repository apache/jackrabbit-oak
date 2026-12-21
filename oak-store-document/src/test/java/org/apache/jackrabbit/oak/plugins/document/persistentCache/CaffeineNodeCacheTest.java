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
package org.apache.jackrabbit.oak.plugins.document.persistentCache;

import java.io.File;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.jackrabbit.oak.cache.CacheLIRS;
import org.apache.jackrabbit.oak.cache.api.Cache;
import org.apache.jackrabbit.oak.cache.api.CacheBuilder;
import org.apache.jackrabbit.oak.plugins.document.MemoryDiffCache;
import org.apache.jackrabbit.oak.plugins.document.Path;
import org.apache.jackrabbit.oak.plugins.document.Revision;
import org.apache.jackrabbit.oak.plugins.document.RevisionVector;
import org.apache.jackrabbit.oak.plugins.document.persistentCache.async.CacheActionDispatcher;
import org.apache.jackrabbit.oak.plugins.document.persistentCache.async.CacheWriteQueue;
import org.apache.jackrabbit.oak.plugins.document.util.StringValue;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.junit.After;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

/** Tests synchronous Caffeine eviction ordering and CacheLIRS fallback in {@link NodeCache}. */
public class CaffeineNodeCacheTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder(new File("target"));

    private final MemoryDiffCache.Key entry = key("entry");
    private final MemoryDiffCache.Key probe = key("probe");
    private final StringValue value = new StringValue("value");
    private final CountDownLatch paused = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);
    private final CountDownLatch drained = new CountDownLatch(1);
    private final ExecutorService executor = Executors.newFixedThreadPool(2);
    private final CacheActionDispatcher dispatcher = new CacheActionDispatcher();
    private final Map<MemoryDiffCache.Key, StringValue> persisted = new ConcurrentHashMap<>() {
        /** Signals that the writer has applied every action preceding the probe. */
        @Override
        public StringValue put(MemoryDiffCache.Key key, StringValue value) {
            StringValue previous = super.put(key, value);
            if (probe.equals(key)) {
                drained.countDown();
            }
            return previous;
        }
    };
    private PersistentCache persistence;
    private NodeCache<MemoryDiffCache.Key, StringValue> cache;
    private boolean pauseCallback;

    /** Releases paused operations and stops both the controlled writer and persistent cache. */
    @After
    public void closeCache() throws Exception {
        resume.countDown();
        dispatcher.stop();
        executor.shutdownNow();
        try {
            Assert.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            if (persistence != null) {
                persistence.close();
            }
        }
    }

    /** An invalidation must win over an eviction callback that has not started yet. */
    @Test
    public void invalidationBeforeEvictionCallbackDoesNotResurrectEntry() throws Exception {
        initialize(1);
        Assert.assertSame(value, cache.get(entry, k -> value));
        pauseCallback = true;
        Future<?> eviction = executor.submit(() -> cache.setMaximumWeight(0));
        Assert.assertTrue("Eviction did not start", paused.await(10, TimeUnit.SECONDS));
        Future<?> invalidation = invalidateConcurrently();
        resume.countDown();
        eviction.get(10, TimeUnit.SECONDS);
        invalidation.get(10, TimeUnit.SECONDS);
        drainWrites();
        Assert.assertNull("A delayed eviction must not persist an invalidated value", persisted.get(entry));
    }

    /** An invalidation must follow an eviction already submitting its persistent write. */
    @Test
    public void invalidationDuringEvictionWriteDoesNotResurrectEntry() throws Exception {
        initialize(1);
        Assert.assertSame(value, cache.get(entry, k -> value));
        cache.writeQueue = Mockito.spy(cache.writeQueue);
        Mockito.doAnswer(invocation -> {
            pause();
            return invocation.callRealMethod();
        }).when(cache.writeQueue).addPut(entry, value);
        Future<?> eviction = executor.submit(() -> cache.setMaximumWeight(0));
        Assert.assertTrue("Eviction write did not start", paused.await(10, TimeUnit.SECONDS));
        Future<?> invalidation = invalidateConcurrently();
        resume.countDown();
        eviction.get(10, TimeUnit.SECONDS);
        invalidation.get(10, TimeUnit.SECONDS);
        drainWrites();
        Assert.assertNull("Invalidation must be queued after the in-flight eviction write", persisted.get(entry));
    }

    /** Used entries still reach the persistent queue when no invalidation occurs. */
    @Test
    public void usedEntryIsPersistedOnEviction() throws Exception {
        initialize(0);
        Assert.assertSame(value, cache.get(entry, k -> value));
        drainWrites();
        Assert.assertSame(value, persisted.get(entry));
    }

    @Test
    public void loaderComputedDiffIsPersistedOnEviction() throws Exception {
        initialize(10);
        Assert.assertNull(cache.getIfPresent(entry));
        PersistentCache.putLoadedIfAbsent(cache, entry, value);
        PersistentCache.putLoadedIfAbsent(cache, entry, new StringValue("another result"));
        cache.setMaximumWeight(0);
        drainWrites();
        Assert.assertSame(value, persisted.get(entry));
    }

    /** Explicit removal and replacement must not be treated as size eviction. */
    @Test
    public void explicitRemovalAndReplacementDoNotPersistEntries() throws Exception {
        initialize(10);
        cache.put(entry, value);
        Assert.assertSame(value, cache.getIfPresent(entry));
        cache.put(entry, new StringValue("replacement"));
        cache.invalidate(entry);
        cache.put(key("other"), value);
        cache.invalidateAll();
        drainWrites();
        Assert.assertEquals(Map.of(probe, value), persisted);
    }

    /** A fresh load after invalidation must survive a concurrent old eviction callback. */
    @Test
    public void reloadAfterInvalidationDoesNotRestoreTheOldValue() throws Exception {
        initialize(0);
        pauseCallback = true;
        Future<StringValue> load = executor.submit(() -> cache.get(entry, k -> value));
        Assert.assertTrue("Eviction did not start", paused.await(10, TimeUnit.SECONDS));
        StringValue replacement = new StringValue("fresh value");
        Future<StringValue> reload = executor.submit(() -> {
            cache.invalidate(entry);
            return cache.get(entry, k -> replacement);
        });
        resume.countDown();
        Assert.assertSame(value, load.get(10, TimeUnit.SECONDS));
        Assert.assertSame(replacement, reload.get(10, TimeUnit.SECONDS));
        drainWrites();
        Assert.assertSame(replacement, persisted.get(entry));
    }

    private Future<?> invalidateConcurrently() throws Exception {
        CountDownLatch invalidating = new CountDownLatch(1);
        Future<?> invalidation = executor.submit(() -> {
            invalidating.countDown();
            cache.invalidate(entry);
        });
        Assert.assertTrue(invalidating.await(10, TimeUnit.SECONDS));
        try {
            invalidation.get(100, TimeUnit.MILLISECONDS);
        } catch (TimeoutException expected) {
            // The invalidation waits only for the in-flight queue submission, never disk I/O.
        }
        return invalidation;
    }

    /** CacheLIRS can still persist entries after cleanup clears their metadata. */
    @Test
    public void cacheLirsPersistsEvictedEntryAfterCleanup() throws Exception {
        persistence = new PersistentCache(folder.newFolder().getAbsolutePath() + ",+asyncDiff");
        Cache<MemoryDiffCache.Key, StringValue> memory = CacheLIRS.<MemoryDiffCache.Key, StringValue>newBuilder()
                .maximumSize(1).segmentCount(1)
                .evictionCallback((key, evictedValue, cause) ->
                        cache.evicted(key, evictedValue, CacheLIRS.toOakCause(cause)))
                .build().asOakCache();
        cache = (NodeCache<MemoryDiffCache.Key, StringValue>) persistence.wrap(null, null, memory, CacheType.DIFF);
        cache.writeQueue = new CacheWriteQueue<>(dispatcher, persistence, persisted);
        cache.put(entry, value);
        cache.cleanUp();
        Assert.assertSame(value, memory.getIfPresent(entry));
        for (int i = 0; i < 10; i++) {
            cache.put(key("replacement" + i), value);
        }
        Assert.assertNull(memory.getIfPresent(entry));
        drainWrites();
        Assert.assertSame(value, persisted.get(entry));
    }

    private void initialize(int capacity) throws Exception {
        persistence = new PersistentCache(folder.newFolder().getAbsolutePath() + ",+asyncDiff");
        Cache<MemoryDiffCache.Key, StringValue> memory = CacheBuilder.<MemoryDiffCache.Key, StringValue>newBuilder()
                .maximumSize(capacity).asyncMaintenance(false)
                .evictionListener((key, evictedValue, cause) -> {
                    if (pauseCallback) {
                        pause();
                    }
                    cache.evicted(key, evictedValue, cause);
                }).build();
        cache = (NodeCache<MemoryDiffCache.Key, StringValue>) persistence.wrapWithOrderedEvictions(
                null, null, memory, CacheType.DIFF, StatisticsProvider.NOOP);
        cache.writeQueue = new CacheWriteQueue<>(dispatcher, persistence, persisted);
    }

    private void pause() {
        paused.countDown();
        try {
            Assert.assertTrue(resume.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void drainWrites() throws Exception {
        Assert.assertTrue(cache.writeQueue.addPut(probe, value));
        executor.submit(dispatcher);
        Assert.assertTrue("Write queue did not drain", drained.await(10, TimeUnit.SECONDS));
    }

    private static MemoryDiffCache.Key key(String name) {
        return new MemoryDiffCache.Key(Path.fromString("/" + name), new RevisionVector(new Revision(1, 0, 1)),
                new RevisionVector(new Revision(2, 0, 1)));
    }
}
