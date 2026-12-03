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
package org.apache.jackrabbit.oak.plugins.index;

import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.ASYNC_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEX_DEFINITIONS_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.REINDEX_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexUtils.createIndexDefinition;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.Closeable;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import javax.management.MBeanServer;
import javax.management.MBeanServerFactory;
import javax.management.ObjectName;

import org.apache.jackrabbit.oak.Oak;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.ContentRepository;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.plugins.index.progress.IndexingProgressReporter;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.plugins.metric.MetricStatisticsProvider;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.DefaultEditor;
import org.apache.jackrabbit.oak.spi.commit.Editor;
import org.apache.jackrabbit.oak.spi.commit.EditorHook;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.security.OpenSecurityProvider;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.toggle.Feature;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.apache.jackrabbit.oak.spi.whiteboard.DefaultWhiteboard;
import org.apache.jackrabbit.oak.spi.whiteboard.Whiteboard;
import org.apache.jackrabbit.oak.spi.whiteboard.WhiteboardUtils;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ReindexProgressTest {

    private final MemoryNodeStore store = new MemoryNodeStore();
    private final IndexEditorProvider editors = (type, definition, root, callback) ->
            definition.getBoolean("probe") ? new WalkingEditor() : new DefaultEditor();
    private final IndexUpdateProvider provider = new IndexUpdateProvider(editors);
    private final EditorHook hook = new EditorHook(provider);
    private final Whiteboard whiteboard = new DefaultWhiteboard();
    private final Feature feature = Feature.newFeature(IndexUpdateProvider.FT_OAK_12568, whiteboard, true);
    private final FeatureToggle toggle = WhiteboardUtils.getServices(whiteboard, FeatureToggle.class).get(0);
    private final IndexManagerMBeanImpl mbean = new IndexManagerMBeanImpl(store, editors, null, feature);
    private final MBeanServer server = MBeanServerFactory.newMBeanServer();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final MetricStatisticsProvider statistics = new MetricStatisticsProvider(server, scheduler);
    private ObjectName name;
    private Visit onEnter = () -> {};

    @Before
    public void setUp() throws Exception {
        assertTrue(toggle.isEnabled());
        provider.setReindexProgress(store, feature, statistics);
        name = new ObjectName("org.apache.jackrabbit.oak:type=IndexManager,name=reindex-test");
        server.registerMBean(mbean, name);
    }

    @After
    public void tearDown() throws Exception {
        server.unregisterMBean(name);
        statistics.close();
        scheduler.shutdownNow();
        feature.close();
    }

    @Test
    public void newAndFlaggedIndexesButNotIncrementalUpdates() throws Exception {
        NodeBuilder builder = contentWithIndex();
        createIndexDefinition(builder.child(INDEX_DEFINITIONS_NAME), "other", false, false, Set.of("bar"), null);
        AtomicLong visits = new AtomicLong();
        AtomicReference<ReindexProgress> traversal = new AtomicReference<>();
        onEnter = () -> {
            assertProgress(visits.incrementAndGet());
            traversal.set(ReindexProgress.getRunning(store).get(0));
        };

        store.merge(builder, hook, CommitInfo.EMPTY);

        // Root, oak:index, both definitions, content and its two children; not :hidden.
        assertEquals(7, visits.get());
        assertEquals(7, traversal.get().getTraversedNodes());
        assertIdleMetrics();
        builder = store.getRoot().builder();
        builder.getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("test").setProperty(REINDEX_PROPERTY_NAME, true);
        builder.getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("other").setProperty(REINDEX_PROPERTY_NAME, true);
        visits.set(0);

        store.merge(builder, hook, CommitInfo.EMPTY);

        assertEquals(7, visits.get());
        assertEquals(7, traversal.get().getTraversedNodes());
        assertIdleMetrics();
        onEnter = this::assertIdleMetrics;
        builder = store.getRoot().builder();
        builder.child("content").child("a").setProperty("foo", "changed");
        store.merge(builder, hook, CommitInfo.EMPTY);
        assertIdleMetrics();
    }

    @Test
    public void asyncReindex() throws Exception {
        NodeBuilder builder = contentWithIndex();
        builder.getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("test").setProperty(ASYNC_PROPERTY_NAME, "async");
        store.merge(builder, EmptyHook.INSTANCE, CommitInfo.EMPTY);
        AtomicLong visits = new AtomicLong();
        try (MetricStatisticsProvider asyncStatistics =
                     new MetricStatisticsProvider(MBeanServerFactory.newMBeanServer(), scheduler);
                AsyncIndexUpdate async = new AsyncIndexUpdate("async", store, editors, asyncStatistics, false)) {
            assertEquals(0L, asyncStatistics.getRegistry().getGauges().get(ReindexProgress.TRAVERSED_NODES).getValue());
            assertEquals(0L, asyncStatistics.getRegistry().getGauges().get(ReindexProgress.DURATION_MILLIS).getValue());
            onEnter = () -> {
                assertProgress(visits.incrementAndGet());
                assertEquals(visits.get(),
                        asyncStatistics.getRegistry().getGauges().get(ReindexProgress.TRAVERSED_NODES).getValue());
            };
            async.setReindexProgressFeature(feature);
            async.run();
            assertFalse(async.getIndexStats().isFailing());
            assertEquals(0L, asyncStatistics.getRegistry().getGauges().get(ReindexProgress.TRAVERSED_NODES).getValue());
            assertEquals(0L, asyncStatistics.getRegistry().getGauges().get(ReindexProgress.DURATION_MILLIS).getValue());
        }

        assertEquals(6, visits.get());
        assertIdleMetrics();
    }

    @Test
    public void subtreeReindexHasItsOwnCount() throws Exception {
        NodeBuilder builder = store.getRoot().builder();
        NodeBuilder content = builder.child("content");
        content.child("a");
        content.child(":hidden");
        createIndexDefinition(content.child(INDEX_DEFINITIONS_NAME), "test", true, false, Set.of("foo"), null)
                .setProperty("probe", true);
        AtomicLong visits = new AtomicLong();
        onEnter = () -> assertProgress(visits.incrementAndGet());

        store.merge(builder, hook, CommitInfo.EMPTY);

        assertEquals(4, visits.get());
        assertIdleMetrics();
    }

    @Test
    public void disabledMonitoringAndIgnoredRequests() throws Exception {
        NodeBuilder builder = contentWithIndex();
        onEnter = this::assertIdleMetrics;
        toggle.setEnabled(false);
        store.merge(builder, hook, CommitInfo.EMPTY);
        toggle.setEnabled(true);

        builder = store.getRoot().builder();
        builder.getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("test").setProperty(REINDEX_PROPERTY_NAME, true);
        provider.setIgnoreReindexFlags(true);
        store.merge(builder, hook, CommitInfo.EMPTY);
        assertTrue(store.getRoot().getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("test")
                .getBoolean(REINDEX_PROPERTY_NAME));

        provider.setIgnoreReindexFlags(false);
        provider.setReindexProgress(null, feature);
        store.merge(store.getRoot().builder(), hook, CommitInfo.EMPTY);
        provider.setReindexProgress(store, null);
        builder = store.getRoot().builder();
        builder.getChildNode(INDEX_DEFINITIONS_NAME).getChildNode("test").setProperty(REINDEX_PROPERTY_NAME, true);
        onEnter = () -> assertTrue(metric("ReindexTraversedNodes") > 0);
        store.merge(builder, hook, CommitInfo.EMPTY);
        assertIdleMetrics();
    }

    @Test
    public void cleanupOnCheckedAndUncheckedFailure() {
        onEnter = () -> {
            assertTrue(gauge(ReindexProgress.TRAVERSED_NODES) > 0);
            throw new CommitFailedException("test", 1, "failed");
        };
        assertThrows(CommitFailedException.class, () -> store.merge(contentWithIndex(), hook, CommitInfo.EMPTY));
        assertIdleMetrics();

        onEnter = () -> {
            assertTrue(gauge(ReindexProgress.TRAVERSED_NODES) > 0);
            throw new IllegalStateException("failed");
        };
        assertThrows(IllegalStateException.class, () -> store.merge(contentWithIndex(), hook, CommitInfo.EMPTY));
        assertIdleMetrics();
    }

    @Test
    public void concurrentTraversalsAreVisibleAndRepositoryScoped() throws Exception {
        NodeState before = store.getRoot();
        NodeState after = contentWithIndex().getNodeState();
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch resume = new CountDownLatch(1);
        onEnter = () -> {
            entered.countDown();
            await(resume);
        };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<NodeState> first = executor.submit(() -> hook.processCommit(before, after, CommitInfo.EMPTY));
            Future<NodeState> second = executor.submit(() -> hook.processCommit(before, after, CommitInfo.EMPTY));
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertEquals(2, metric("ReindexTraversedNodes"));
            assertEquals(2, gauge(ReindexProgress.TRAVERSED_NODES));
            toggle.setEnabled(false);
            assertEquals(2, metric("ReindexTraversedNodes"));
            long duration = gauge(ReindexProgress.DURATION_MILLIS);
            TimeUnit.MILLISECONDS.sleep(20);
            assertTrue(gauge(ReindexProgress.DURATION_MILLIS) > duration);
            IndexManagerMBeanImpl other = new IndexManagerMBeanImpl(new MemoryNodeStore(), editors, null);
            assertEquals(0, other.getReindexTraversedNodes());
            assertEquals(0, other.getReindexDurationMillis());
            resume.countDown();
            first.get(10, TimeUnit.SECONDS);
            second.get(10, TimeUnit.SECONDS);
            assertIdleMetrics();
        } finally {
            resume.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void aggregateMetricsAcrossLanes() throws Exception {
        IndexingProgressReporter firstReporter = new IndexingProgressReporter(
                IndexUpdateCallback.NOOP, NodeTraversalCallback.NOOP);
        IndexingProgressReporter secondReporter = new IndexingProgressReporter(
                IndexUpdateCallback.NOOP, NodeTraversalCallback.NOOP);
        assertIdleMetrics();
        try (ReindexProgress first = ReindexProgress.start(store, firstReporter, feature)) {
            firstReporter.traversedNode(() -> "/");
            TimeUnit.MILLISECONDS.sleep(20);
            try (ReindexProgress second = ReindexProgress.start(store, secondReporter, feature)) {
                secondReporter.traversedNode(() -> "/");
                secondReporter.traversedNode(() -> "/content");
                TimeUnit.MILLISECONDS.sleep(20);

                assertEquals(3, metric("ReindexTraversedNodes"));
                assertEquals(3, gauge(ReindexProgress.TRAVERSED_NODES));
                long secondElapsed = second.getElapsedMillis();
                long before = first.getElapsedMillis();
                long elapsed = gauge(ReindexProgress.DURATION_MILLIS);
                assertTrue(elapsed > 0);
                assertTrue(elapsed >= before);
                assertTrue(elapsed <= first.getElapsedMillis());
                assertTrue(elapsed >= secondElapsed);
            }
            assertEquals(1, metric("ReindexTraversedNodes"));
            assertTrue(metric("ReindexDurationMillis") > 0);
        }
        assertIdleMetrics();
    }

    @Test
    public void oakWiresRuntimeToggleToSynchronousReindexing() throws Exception {
        Oak oak = new Oak(store).with(editors).with(new OpenSecurityProvider());
        try (MetricStatisticsProvider oakStatistics =
                     new MetricStatisticsProvider(MBeanServerFactory.newMBeanServer(), scheduler)) {
            oak.getWhiteboard().register(StatisticsProvider.class, oakStatistics, Map.of());
            ContentRepository repository = oak.createContentRepository();
            try (Closeable ignored = (Closeable) repository;
                    ContentSession session = repository.login(null, null)) {
                FeatureToggle oakToggle = WhiteboardUtils.getServices(oak.getWhiteboard(), FeatureToggle.class).stream()
                        .filter(t -> IndexUpdateProvider.FT_OAK_12568.equals(t.getName())).findFirst().orElseThrow();
                assertTrue(oakToggle.isEnabled());
                Root root = session.getLatestRoot();
                Tree index = root.getTree("/").addChild(INDEX_DEFINITIONS_NAME).addChild("test");
                index.setProperty("jcr:primaryType", IndexConstants.INDEX_DEFINITIONS_NODE_TYPE, Type.NAME);
                index.setProperty(IndexConstants.TYPE_PROPERTY_NAME, "property");
                index.setProperty(REINDEX_PROPERTY_NAME, true);
                index.setProperty("probe", true);
                AtomicLong visits = new AtomicLong();
                onEnter = () -> {
                    visits.incrementAndGet();
                    assertTrue(metric("ReindexTraversedNodes") > 0);
                    assertTrue((Long) oakStatistics.getRegistry().getGauges()
                            .get(ReindexProgress.TRAVERSED_NODES).getValue() > 0);
                };
                root.commit();
                assertTrue(visits.get() > 0);
                assertIdleMetrics();

                oakToggle.setEnabled(false);
                onEnter = this::assertIdleMetrics;
                index.setProperty(REINDEX_PROPERTY_NAME, true);
                root.commit();
                assertIdleMetrics();
            }
        }
        assertTrue(WhiteboardUtils.getServices(oak.getWhiteboard(), FeatureToggle.class).isEmpty());
    }

    private NodeBuilder contentWithIndex() {
        NodeBuilder builder = store.getRoot().builder();
        NodeBuilder content = builder.child("content");
        content.child("a").setProperty("foo", "value");
        content.child("b");
        content.child(":hidden");
        createIndexDefinition(builder.child(INDEX_DEFINITIONS_NAME), "test", false, false, Set.of("foo"), null)
                .setProperty("probe", true);
        return builder;
    }

    private long gauge(String metricName) {
        try {
            ObjectName metric = new ObjectName("org.apache.jackrabbit.oak:type=Metrics,name=" + metricName);
            return (Long) server.getAttribute(metric, "Value");
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private void assertProgress(long count) {
        assertEquals(count, metric("ReindexTraversedNodes"));
        assertEquals(count, gauge(ReindexProgress.TRAVERSED_NODES));
    }

    private long metric(String attribute) {
        try {
            return (Long) server.getAttribute(name, attribute);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private void assertIdleMetrics() {
        assertEquals(0, metric("ReindexTraversedNodes"));
        assertEquals(0, metric("ReindexDurationMillis"));
        assertEquals(0, gauge(ReindexProgress.TRAVERSED_NODES));
        assertEquals(0, gauge(ReindexProgress.DURATION_MILLIS));
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private interface Visit {
        void run() throws CommitFailedException;
    }

    private class WalkingEditor extends DefaultEditor {
        @Override
        public void enter(NodeState before, NodeState after) throws CommitFailedException {
            onEnter.run();
        }

        @Override
        public Editor childNodeAdded(String name, NodeState after) {
            return this;
        }

        @Override
        public Editor childNodeChanged(String name, NodeState before, NodeState after) {
            return this;
        }
    }
}
