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
package org.apache.jackrabbit.oak.plugins.index.lucene.property;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.apache.jackrabbit.oak.InitialContent;
import org.apache.jackrabbit.oak.Oak;
import org.apache.jackrabbit.oak.api.ContentRepository;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.commons.PathUtils;
import org.apache.jackrabbit.oak.commons.concurrent.ExecutorCloser;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexInfoServiceImpl;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexUpdate;
import org.apache.jackrabbit.oak.plugins.index.counter.NodeCounterEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexCopier;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexTracker;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.hybrid.IndexingQueue;
import org.apache.jackrabbit.oak.plugins.index.lucene.hybrid.NRTIndexFactory;
import org.apache.jackrabbit.oak.plugins.index.lucene.internal.LuceneFeatureToggles;
import org.apache.jackrabbit.oak.plugins.index.lucene.reader.DefaultIndexReaderFactory;
import org.apache.jackrabbit.oak.plugins.index.lucene.util.LuceneIndexDefinitionBuilder;
import org.apache.jackrabbit.oak.plugins.index.nodetype.NodeTypeIndexProvider;
import org.apache.jackrabbit.oak.plugins.index.property.PropertyIndexEditorProvider;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.query.AbstractQueryTest;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.Observer;
import org.apache.jackrabbit.oak.spi.mount.Mounts;
import org.apache.jackrabbit.oak.spi.query.QueryIndexProvider;
import org.apache.jackrabbit.oak.spi.security.OpenSecurityProvider;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.spi.whiteboard.Whiteboard;
import org.apache.jackrabbit.oak.spi.whiteboard.WhiteboardUtils;
import org.apache.jackrabbit.oak.stats.Clock;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static java.util.Collections.singletonList;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Checks that an entry of a synchronous (non unique) property index stays visible
 * while {@link PropertyIndexCleaner} switches and purges buckets and the query side
 * {@link IndexTracker} has not yet seen the latest async index update.
 */
public class SyncPropertyIndexCleanerRaceTest extends AbstractQueryTest {
    private static final String INDEX_PATH = "/oak:index/foo";
    private static final String QUERY = "select [jcr:path] from [nt:base] where [foo] = 'bar'";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder(new File("target"));

    private final ExecutorService executorService = Executors.newFixedThreadPool(2);
    private final NodeStore nodeStore = new MemoryNodeStore();
    private IndexCopier copier;
    private NRTIndexFactory nrtIndexFactory;
    private IndexTracker tracker;
    private LuceneIndexProvider luceneIndexProvider;
    private Whiteboard wb;

    // when set, commits are not passed to the IndexTracker (simulates a lagging BackgroundObserver)
    private volatile boolean trackerPaused;
    private boolean originalToggleValue;
    private long lastAsyncIndexedTo = -1L;

    @Before
    public void setUp() {
        setTraversalEnabled(false);
        originalToggleValue = LuceneFeatureToggles.FT_OAK_12574_ENABLE.get();
        LuceneFeatureToggles.FT_OAK_12574_ENABLE.set(true);
    }

    @After
    public void tearDown() throws IOException {
        LuceneFeatureToggles.FT_OAK_12574_ENABLE.set(originalToggleValue);
        if (luceneIndexProvider != null) {
            luceneIndexProvider.close();
        }
        if (nrtIndexFactory != null) {
            nrtIndexFactory.close();
        }
        if (copier != null) {
            copier.close();
        }
        new ExecutorCloser(executorService).close();
    }

    @Override
    protected ContentRepository createRepository() {
        try {
            copier = new IndexCopier(executorService, temporaryFolder.getRoot());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        nrtIndexFactory = new NRTIndexFactory(copier, Clock.SIMPLE, 1000, StatisticsProvider.NOOP);
        tracker = new IndexTracker(
                new DefaultIndexReaderFactory(Mounts.defaultMountInfoProvider(), copier), nrtIndexFactory);
        luceneIndexProvider = new LuceneIndexProvider(tracker);
        LuceneIndexEditorProvider editorProvider = new LuceneIndexEditorProvider(copier, tracker, null, null,
                Mounts.defaultMountInfoProvider());
        editorProvider.setIndexingQueue(mock(IndexingQueue.class));

        Oak oak = new Oak(nodeStore)
                .with(new InitialContent())
                .with(new OpenSecurityProvider())
                .with((QueryIndexProvider) luceneIndexProvider)
                .with((Observer) (r, info) -> {
                    if (!trackerPaused) {
                        luceneIndexProvider.contentChanged(r, info);
                    }
                })
                .with(editorProvider)
                .with(new PropertyIndexEditorProvider())
                .with(new NodeTypeIndexProvider())
                .with(new NodeCounterEditorProvider())
                //Effectively disable async indexing auto run
                .withAsyncIndexing("async", TimeUnit.DAYS.toSeconds(1));
        wb = oak.getWhiteboard();
        return oak.createContentRepository();
    }

    /**
     * Even when the retention window elapses while the local IndexTracker is still stalled,
     * the cleaner holds the previous bucket until the local tracker refreshes, and then purges
     * it on the next scheduled run without requiring another async cycle.
     */
    @Test
    public void entryVisibleWhenCleanerRunsBeforeAndAfterTrackerRefresh() throws Exception {
        long retentionMs = 100;
        Clock.Virtual clock = new Clock.Virtual();
        PropertyIndexCleaner cleaner = createIndexAndCleaner(clock, retentionMs);

        trackerPaused = true;
        createPath("/test/a").setProperty("foo", "bar");
        root.commit();
        assertQuery(QUERY, singletonList("/test/a"));

        // Cycle 1 + cleaner: bucket 1 switched to previous
        runAsyncIndex();
        clock.waitUntil(1000);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        // Cycle 2 covers bucket 1 in Lucene, but tracker is paused -> retained even past retentionMs!
        createPath("/test/b").setProperty("baz", "qux");
        root.commit();
        runAsyncIndex();
        clock.waitUntil(1050);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        // Advance clock well past retentionMs while tracker is still paused: still retained!
        clock.waitUntil(5000);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();
        assertQuery(QUERY, singletonList("/test/a"));

        // Refresh tracker; next scheduled cleaner run purges bucket 1 with no new commits needed
        trackerPaused = false;
        luceneIndexProvider.contentChanged(nodeStore.getRoot(), CommitInfo.EMPTY_EXTERNAL);
        clock.waitUntil(5100);
        assertTrue(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();
        assertQuery(QUERY, singletonList("/test/a"));
    }

    /**
     * Proves the race reproduces when FT_OAK-12574 is disabled: the cleaner purges the previous
     * bucket immediately after async cycle 2 while the IndexTracker is still behind, so the query misses.
     */
    @Test
    public void entryMissedWhenFeatureToggleDisabled() throws Exception {
        LuceneFeatureToggles.FT_OAK_12574_ENABLE.set(false);
        PropertyIndexCleaner cleaner = createIndexAndCleaner(Clock.SIMPLE, 200);

        trackerPaused = true;
        createPath("/test/a").setProperty("foo", "bar");
        root.commit();
        assertQuery(QUERY, singletonList("/test/a"));

        runAsyncIndex();
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        createPath("/test/b").setProperty("baz", "qux");
        root.commit();
        runAsyncIndex();
        assertTrue(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();

        assertQuery(QUERY, Collections.emptyList());
    }

    /**
     * When an async cycle completes shortly after a bucket switch (much sooner than retentionMs)
     * and the repository then goes idle, the cleaner detects coverage from the async checkpoint
     * and purges the previous bucket on the next scheduled run after retentionMs elapses.
     */
    @Test
    public void bucketPurgedWhenRepositoryGoesIdleAfterAsyncCoverage() throws Exception {
        long retentionMs = 5_000;
        Clock.Virtual clock = new Clock.Virtual();
        PropertyIndexCleaner cleaner = createIndexAndCleaner(clock, retentionMs);

        createPath("/test/a").setProperty("foo", "bar");
        root.commit();

        runAsyncIndex();
        clock.waitUntil(1000);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        // Async cycle runs immediately (<< retentionMs) and indexes everything, then repo goes idle
        createPath("/test/b").setProperty("baz", "qux");
        root.commit();
        runAsyncIndex();
        luceneIndexProvider.contentChanged(nodeStore.getRoot(), CommitInfo.EMPTY_EXTERNAL);

        clock.waitUntil(1050);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        // No further commits or async runs; once retention elapses on cleaner clock, scheduled run purges bucket 1
        clock.waitUntil(1050 + retentionMs + 50);
        assertTrue(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();
        assertQuery(QUERY, singletonList("/test/a"));
    }

    /**
     * The tracker gets async cycle 1 and the cleaner's bucket switch in one delivery,
     * while the switched out bucket holds an entry written after cycle 1 started.
     */
    @Test
    public void entryVisibleWhenTrackerSeesAsyncCycleAndSwitchTogether() throws Exception {
        long retentionMs = 100;
        Clock.Virtual clock = new Clock.Virtual();
        PropertyIndexCleaner cleaner = createIndexAndCleaner(clock, retentionMs);

        trackerPaused = true;
        createPath("/test/c").setProperty("foo", "other");
        root.commit();
        runAsyncIndex();
        createPath("/test/a").setProperty("foo", "bar");
        root.commit();
        clock.waitUntil(1000);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        luceneIndexProvider.contentChanged(nodeStore.getRoot(), CommitInfo.EMPTY_EXTERNAL);

        createPath("/test/b").setProperty("baz", "qux");
        root.commit();
        runAsyncIndex();
        clock.waitUntil(1050);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();

        assertQuery(QUERY, singletonList("/test/a"));
    }

    @Test
    public void deletedAndUpdatedNodesHandledWhileBucketRetained() throws Exception {
        long retentionMs = 100;
        Clock.Virtual clock = new Clock.Virtual();
        PropertyIndexCleaner cleaner = createIndexAndCleaner(clock, retentionMs);

        trackerPaused = true;
        createPath("/test/a").setProperty("foo", "bar");
        root.commit();
        assertQuery(QUERY, singletonList("/test/a"));

        // Switch bucket 1 (containing /test/a -> bar) to previous
        runAsyncIndex();
        clock.waitUntil(1000);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        // Delete /test/a while bucket 1 is still retained and tracker is lagging: must not return ghost hit
        root.getTree("/test/a").remove();
        root.commit();
        assertQuery(QUERY, Collections.emptyList());

        // Recreate /test/a with a different value: old value stays empty, new value is visible
        createPath("/test/a").setProperty("foo", "baz");
        root.commit();
        assertQuery(QUERY, Collections.emptyList());
        assertQuery("select [jcr:path] from [nt:base] where [foo] = 'baz'", singletonList("/test/a"));

        // Update /test/a back to 'bar': appears in both head and retained previous, must be deduplicated
        root.getTree("/test/a").setProperty("foo", "bar");
        root.commit();
        assertQuery(QUERY, singletonList("/test/a"));

        // Delete again and verify empty result persists after async + tracker refresh + retention + purge
        root.getTree("/test/a").remove();
        root.commit();
        assertQuery(QUERY, Collections.emptyList());

        runAsyncIndex();
        clock.waitUntil(1050);
        assertFalse(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));

        trackerPaused = false;
        luceneIndexProvider.contentChanged(nodeStore.getRoot(), CommitInfo.EMPTY_EXTERNAL);
        clock.waitUntil(1200);
        assertTrue(cleaner.performCleanup(false).purgedIndexPaths.contains(INDEX_PATH));
        root.refresh();
        assertQuery(QUERY, Collections.emptyList());
    }

    private PropertyIndexCleaner createIndexAndCleaner(Clock clock, long retentionMillis) throws Exception {
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.async("async", "nrt");
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        defnb.build(createPath(INDEX_PATH));
        root.commit();
        runAsyncIndex();
        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> singletonList(INDEX_PATH),
                new AsyncIndexInfoServiceImpl(nodeStore), StatisticsProvider.NOOP);
        cleaner.setClock(clock);
        cleaner.setIndexTracker(tracker);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, retentionMillis);
        return cleaner;
    }

    private void runAsyncIndex() throws InterruptedException {
        while (System.currentTimeMillis() <= lastAsyncIndexedTo) {
            Thread.sleep(1);
        }
        AsyncIndexUpdate async = (AsyncIndexUpdate) WhiteboardUtils.getService(wb,
                Runnable.class, (Predicate<Runnable>) input -> input instanceof AsyncIndexUpdate);
        assertNotNull(async);
        async.run();
        assertFalse("AsyncIndexUpdate failed", async.isFailing());
        Long updatedTo = new AsyncIndexInfoServiceImpl(nodeStore).getIndexedUptoPerLane().get("async");
        if (updatedTo != null) {
            lastAsyncIndexedTo = updatedTo;
        }
        root.refresh();
    }

    private Tree createPath(String path) {
        Tree base = root.getTree("/");
        for (String e : PathUtils.elements(path)) {
            base = base.hasChild(e) ? base.getChild(e) : base.addChild(e);
        }
        return base;
    }
}
