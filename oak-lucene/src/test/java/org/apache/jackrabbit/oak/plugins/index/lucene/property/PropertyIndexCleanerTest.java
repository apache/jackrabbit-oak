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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.jackrabbit.oak.InitialContent;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.collections.ListUtils;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexInfo;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexInfoService;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexInfoServiceImpl;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexTracker;
import org.apache.jackrabbit.oak.plugins.index.lucene.property.PropertyIndexCleaner.CleanupStats;
import org.apache.jackrabbit.oak.plugins.index.lucene.util.LuceneIndexDefinitionBuilder;
import org.apache.jackrabbit.oak.plugins.index.search.IndexDefinition;
import org.apache.jackrabbit.oak.plugins.index.search.PropertyDefinition;
import org.apache.jackrabbit.oak.plugins.index.search.PropertyUpdateCallback;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.plugins.memory.PropertyValues;
import org.apache.jackrabbit.oak.query.index.FilterImpl;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStateUtils;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.stats.Clock;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.jetbrains.annotations.Nullable;
import org.junit.Before;
import org.junit.Test;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import static java.util.Arrays.asList;
import static org.apache.jackrabbit.oak.api.CommitFailedException.CONSTRAINT;
import static org.apache.jackrabbit.oak.commons.PathUtils.getName;
import static org.apache.jackrabbit.oak.commons.PathUtils.getParentPath;
import static org.apache.jackrabbit.oak.plugins.index.lucene.TestUtil.child;
import static org.apache.jackrabbit.oak.plugins.memory.PropertyStates.createProperty;
import static org.apache.jackrabbit.oak.spi.state.NodeStateUtils.getNode;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

public class PropertyIndexCleanerTest {
    private NodeStore nodeStore = new MemoryNodeStore();
    private SimpleAsyncInfoService asyncService = new SimpleAsyncInfoService();
    private Clock clock = new Clock.Virtual();

    @Before
    public void setUp() throws CommitFailedException {
        NodeBuilder nb = nodeStore.getRoot().builder();
        new InitialContent().initialize(nb);
        merge(nb);
    }

    @Test
    public void syncIndexPaths() throws Exception{
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner =
                newCleaner(indexPath);

        //As index is yet not update it would not show up in sync index paths
        assertThat(cleaner.getSyncIndexPaths(), empty());

        NodeBuilder builder = nodeStore.getRoot().builder();
        PropertyIndexUpdateCallback cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/a", "foo", "bar");
        merge(builder);

        //Post update it would show up
        assertThat(cleaner.getSyncIndexPaths(), containsInAnyOrder(indexPath));
    }

    @Test
    public void simplePropertyIndexCleaning() throws Exception{
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner =
                newCleaner(indexPath);

        NodeBuilder builder = nodeStore.getRoot().builder();
        PropertyIndexUpdateCallback cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/a", "foo", "bar");
        merge(builder);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        //------------------------ Run 1
        asyncService.addInfo("async", 1000);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        builder = nodeStore.getRoot().builder();
        cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/b", "foo", "bar");
        merge(builder);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a", "/b"));

        //------------------------ Run 2
        asyncService.addInfo("async", 2000);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);

        //Now /a would be part of removed bucket
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/b"));

        //------------------------ Run 3
        asyncService.addInfo("async", 3000);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);

        //With another run /b would also be removed
        assertThat(query(indexPath, "foo", "bar"), empty());
    }

    @Test
    public void uniqueIndexCleaning() throws Exception{
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().unique();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner =
                newCleaner(indexPath);
        cleaner.setCreatedTimeThreshold(TimeUnit.MILLISECONDS, 100);

        clock.waitUntil(1000);

        NodeBuilder builder = nodeStore.getRoot().builder();
        builder.child("a").setProperty("foo", "bar");
        PropertyIndexUpdateCallback cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/a", "foo", "bar");
        cb.done();
        merge(builder);

        clock.waitUntil(1150);

        builder = nodeStore.getRoot().builder();
        builder.child("b").setProperty("foo", "bar2");
        cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/b", "foo", "bar2");
        cb.done();
        merge(builder);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));
        assertThat(query(indexPath, "foo", "bar2"), containsInAnyOrder("/b"));

        //------------------------ Run 1
        asyncService.addInfo("async", 1200);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);
        assertJsonInfo(indexPath, "{\n" +
                "  \"foo\": {\n" +
                "    \"entryCount\": 1,\n" +
                "    \"unique\": true\n" +
                "  }\n" +
                "}");

        // /a would be purged, /b would be retained as its created time 1150 is not older than 100 wrt
        // indexer time of 1200
        assertThat(query(indexPath, "foo", "bar"), empty());
        assertThat(query(indexPath, "foo", "bar2"), containsInAnyOrder("/b"));

        builder = nodeStore.getRoot().builder();
        builder.child("c").setProperty("foo", "bar2");
        cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/c", "foo", "bar2");

        try{
            cb.done();
            fail();
        } catch (CommitFailedException e){
            assertEquals(CONSTRAINT,e.getType());
        }

        //------------------------ Run 2
        asyncService.addInfo("async", 1400);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);

        //Both entries would have been purged
        assertThat(query(indexPath, "foo", "bar"), empty());
        assertThat(query(indexPath, "foo", "bar2"), empty());
    }

    @Test
    public void noRunPerformedIfNoChangeInAsync() throws Exception{
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner =
                newCleaner(indexPath);

        NodeBuilder builder = nodeStore.getRoot().builder();
        PropertyIndexUpdateCallback cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/a", "foo", "bar");
        merge(builder);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        //------------------------ Run 1
        asyncService.addInfo("async", 1000);
        assertCleanUpPerformed(cleaner.performCleanup(false), true);
        assertJsonInfo(indexPath, "{\n" +
                "  \"foo\": {\n" +
                "    \"1\": {\n" +
                "      \"type\": \"previous\",\n" +
                "      \"keyCount\": 1,\n" +
                "      \"entryCount\": 1,\n" +
                "      \"totalCount\": 3\n" +
                "    },\n" +
                "    \"2\": {\n" +
                "      \"type\": \"head\",\n" +
                "      \"keyCount\": 0,\n" +
                "      \"entryCount\": 0,\n" +
                "      \"totalCount\": 1\n" +
                "    }\n" +
                "  }\n" +
                "}");

        //Second run should not run
        assertCleanUpPerformed(cleaner.performCleanup(false), false);
    }

    @Test
    public void bucketRetainedUntilCheckpointCoversAndRetentionPassed() throws Exception {
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner = newCleaner(indexPath);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, 100);

        NodeBuilder builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/a", "foo", "bar");
        merge(builder);

        // Checkpoint created BEFORE the cleaner switches bucket 1 out of head (checkpoint gap)
        String cpBeforeSwitch = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));

        //------------------------ Run 1: bucket 1 with /a switched to previous
        clock.waitUntil(1000);
        setAsyncCheckpoint("async", cpBeforeSwitch);
        asyncService.addInfoWithoutCheckpoint("async", 900);
        cleaner.performCleanup(false);

        builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/b", "foo", "bar");
        merge(builder);

        //------------------------ Run 2: lastIndexedTo moved, but checkpoint was taken before switch -> retained
        clock.waitUntil(1200);
        asyncService.addInfoWithoutCheckpoint("async", 1050);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a", "/b"));

        //------------------------ Missing/released checkpoint -> safely retained
        setAsyncCheckpoint("async", "released-checkpoint");
        asyncService.addInfoWithoutCheckpoint("async", 1075);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a", "/b"));

        //------------------------ Missing checkpoint property on :async (lane reset) -> fail-closed (retained)
        clearAsyncCheckpoint("async");
        asyncService.addInfoWithoutCheckpoint("async", 1090);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        clock.waitUntil(1350);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a", "/b"));

        //------------------------ Run 3: checkpoint taken AFTER switch -> coveredAt set, held for retention
        String cpAfterSwitch = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncCheckpoint("async", cpAfterSwitch);
        clock.waitUntil(1400);
        asyncService.addInfoWithoutCheckpoint("async", 1100);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a", "/b"));

        //------------------------ Run 4: repo is idle (no async change), retention elapsed -> purged!
        clock.waitUntil(1500);
        assertEquals(1, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/b"));

        //------------------------ Run 5: no pending retention left -> idle run is skipped
        assertCleanUpPerformed(cleaner.performCleanup(false), false);
    }

    @Test
    public void laggingOrBadIndexTrackerBlocksPurgeUntilHealthy() throws Exception {
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        IndexTracker tracker = new IndexTracker();
        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> asList("/oak:index/uuid", indexPath),
                new AsyncIndexInfoServiceImpl(nodeStore), StatisticsProvider.NOOP);
        cleaner.setClock(clock);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, 0);
        cleaner.setIndexTracker(tracker);

        NodeBuilder builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/a", "foo", "bar");
        merge(builder);

        // Run 1: switch bucket 1 -> previous
        String cp1 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp1, "2026-01-01T00:00:01.000Z");
        tracker.update(nodeStore.getRoot());
        clock.waitUntil(1000);
        cleaner.performCleanup(false);

        // Run 2: async covers bucket 1, but tracker has NOT updated yet -> retained despite retention=0
        String cp2 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp2, "2026-01-01T00:00:02.000Z");
        clock.waitUntil(2000);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        // Tracker updates root, but index is marked bad in BadIndexTracker -> still retained
        tracker.update(nodeStore.getRoot());
        tracker.getBadIndexTracker().markBadPersistedIndex(indexPath, new RuntimeException("corrupt"));
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        // Once index is healthy again, scheduled cleanup purges bucket 1 without needing a new async run
        tracker.getBadIndexTracker().markGoodIndex(indexPath);
        assertEquals(1, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), empty());
    }

    @Test
    public void badIndexForReadDoesNotBlockPurgeAndPersistedBadReleasesAfterCap() throws Exception {
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        IndexTracker tracker = new IndexTracker();
        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> asList("/oak:index/uuid", indexPath),
                new AsyncIndexInfoServiceImpl(nodeStore), StatisticsProvider.NOOP);
        cleaner.setClock(clock);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, 100);
        cleaner.setIndexTracker(tracker);

        NodeBuilder builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/a", "foo", "bar");
        merge(builder);

        String cp1 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp1, "2026-01-01T00:00:01.000Z");
        tracker.update(nodeStore.getRoot());
        clock.waitUntil(1000);
        cleaner.performCleanup(false);

        // Cover bucket 1, update tracker, mark bad-for-read (queries don't use bad-for-read index): must NOT block purge
        String cp2 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp2, "2026-01-01T00:00:02.000Z");
        tracker.update(nodeStore.getRoot());
        tracker.getBadIndexTracker().markBadIndexForRead(indexPath, new RuntimeException("unreadable"));
        clock.waitUntil(1100);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        clock.waitUntil(1200);
        assertEquals(1, cleaner.performCleanup(false).purgedBucketCount);
        tracker.getBadIndexTracker().markGoodIndex(indexPath);

        // Now test badPersistedIndex: held past retention up to max(5m, 10*retention), then force-released
        long fiveMinMs = TimeUnit.MINUTES.toMillis(5);
        builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/b", "foo", "bar");
        merge(builder);
        String cp3 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp3, "2026-01-01T00:00:03.000Z");
        tracker.update(nodeStore.getRoot());
        clock.waitUntil(2000);
        cleaner.performCleanup(false);

        String cp4 = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cp4, "2026-01-01T00:00:04.000Z");
        tracker.update(nodeStore.getRoot());
        tracker.getBadIndexTracker().markBadPersistedIndex(indexPath, new RuntimeException("reopen failed"));
        clock.waitUntil(2100);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        clock.waitUntil(2100 + fiveMinMs - 1);
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        clock.waitUntil(2100 + fiveMinMs);
        assertEquals(1, cleaner.performCleanup(false).purgedBucketCount);
        assertCleanUpPerformed(cleaner.performCleanup(false), false);
    }

    @Test
    public void consistentRootSnapshotUsedForAsyncInfoAndCheckpoint() throws Exception {
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        IndexTracker tracker = new IndexTracker();
        AsyncIndexInfoServiceImpl delegate = new AsyncIndexInfoServiceImpl(nodeStore);
        AtomicBoolean advanceConcurrently = new AtomicBoolean();
        AsyncIndexInfoService racingAsyncService = new AsyncIndexInfoService() {
            @Override
            public Iterable<String> getAsyncLanes() {
                return delegate.getAsyncLanes();
            }

            @Override
            public Iterable<String> getAsyncLanes(NodeState root) {
                return delegate.getAsyncLanes(root);
            }

            @Nullable
            @Override
            public AsyncIndexInfo getInfo(String name) {
                return delegate.getInfo(name);
            }

            @Nullable
            @Override
            public AsyncIndexInfo getInfo(String name, NodeState root) {
                return delegate.getInfo(name, root);
            }

            @Override
            public Map<String, Long> getIndexedUptoPerLane() {
                Map<String, Long> res = delegate.getIndexedUptoPerLane();
                advanceIfArmed();
                return res;
            }

            @Override
            public Map<String, Long> getIndexedUptoPerLane(NodeState root) {
                Map<String, Long> res = delegate.getIndexedUptoPerLane(root);
                advanceIfArmed();
                return res;
            }

            private void advanceIfArmed() {
                if (advanceConcurrently.compareAndSet(true, false)) {
                    try {
                        String cpCovering = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
                        setAsyncLaneState("async", cpCovering, "2026-01-01T00:00:03.000Z");
                    } catch (CommitFailedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        };

        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> asList(indexPath),
                racingAsyncService, StatisticsProvider.NOOP);
        cleaner.setClock(clock);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, 0);
        cleaner.setIndexTracker(tracker);

        NodeBuilder builder = nodeStore.getRoot().builder();
        propertyUpdated(newCallback(builder, indexPath), indexPath, "/a", "foo", "bar");
        merge(builder);

        // Checkpoint taken BEFORE switch (does NOT cover bucket 1)
        String cpBeforeSwitch = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
        setAsyncLaneState("async", cpBeforeSwitch, "2026-01-01T00:00:01.000Z");
        clock.waitUntil(1000);
        cleaner.performCleanup(false);

        // Advance to T=2s STILL with cpBeforeSwitch, and update tracker to T=2s.
        // Arm concurrent advance to T=3s (with cpCovering) right after asyncInfo is read!
        setAsyncLaneState("async", cpBeforeSwitch, "2026-01-01T00:00:02.000Z");
        tracker.update(nodeStore.getRoot());
        advanceConcurrently.set(true);
        clock.waitUntil(2000);

        // Must NOT purge: tracker is only at T=2s (cpBeforeSwitch), NOT T=3s (cpCovering)!
        assertEquals(0, cleaner.performCleanup(false).purgedBucketCount);
        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));
    }

    @Test
    public void bucketRetentionTimeValidation() {
        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> asList("/oak:index/foo"),
                asyncService, StatisticsProvider.NOOP);
        assertEquals(PropertyIndexCleaner.DEFAULT_BUCKET_RETENTION_MILLIS, cleaner.getBucketRetentionMillis());

        cleaner.setBucketRetentionTime(TimeUnit.SECONDS, 60);
        assertEquals(TimeUnit.SECONDS.toMillis(60), cleaner.getBucketRetentionMillis());

        cleaner.setBucketRetentionTime(TimeUnit.SECONDS, 0);
        assertEquals(0L, cleaner.getBucketRetentionMillis());

        // Negative values fall back to default retention
        cleaner.setBucketRetentionTime(TimeUnit.SECONDS, -5);
        assertEquals(PropertyIndexCleaner.DEFAULT_BUCKET_RETENTION_MILLIS, cleaner.getBucketRetentionMillis());
    }

    @Test
    public void recursiveDelete() throws Exception{
        LuceneIndexDefinitionBuilder defnb = new LuceneIndexDefinitionBuilder();
        defnb.indexRule("nt:base").property("foo").propertyIndex().sync();
        String indexPath = "/oak:index/foo";
        addIndex(indexPath, defnb);

        PropertyIndexCleaner cleaner =
                newCleaner(indexPath);
        cleaner.setRecursiveDelete(true);

        NodeBuilder builder = nodeStore.getRoot().builder();
        PropertyIndexUpdateCallback cb = newCallback(builder, indexPath);
        propertyUpdated(cb, indexPath, "/a", "foo", "bar");
        merge(builder);

        assertThat(query(indexPath, "foo", "bar"), containsInAnyOrder("/a"));

        //------------------------ Run 1
        asyncService.addInfo("async", 1000);
        CleanupStats stats = cleaner.performCleanup(false);
        assertCleanUpPerformed(stats, true);

        asyncService.addInfo("async", 2000);
        stats = cleaner.performCleanup(false);

        //1 - for bucket
        //1 - for indexed value 'bar'
        //1 - for indexed path 'a'
        assertEquals(3, stats.numOfNodesDeleted);

    }

    /**
     * Cleaner on the test clock without bucket retention, so a bucket is purged on the next switch
     */
    private PropertyIndexCleaner newCleaner(String indexPath) {
        PropertyIndexCleaner cleaner = new PropertyIndexCleaner(nodeStore, () -> asList("/oak:index/uuid", indexPath),
                asyncService, StatisticsProvider.NOOP);
        cleaner.setClock(clock);
        cleaner.setBucketRetentionTime(TimeUnit.MILLISECONDS, 0);
        return cleaner;
    }

    private void assertCleanUpPerformed(CleanupStats stats, boolean expected) {
        assertEquals(expected, stats.cleanupPerformed);
    }

    private void assertJsonInfo(String indexPath, String expectedJson) {
        NodeState idx = NodeStateUtils.getNode(nodeStore.getRoot(), indexPath);
        String json = new HybridPropertyIndexInfo(idx).getInfoAsJson();
        JsonObject j1 = (JsonObject) JsonParser.parseString(json);
        JsonObject j2 = (JsonObject) JsonParser.parseString(expectedJson);

        if (!j1.equals(j2)){
            assertEquals(j1, j2);
        }
    }

    private void addIndex(String indexPath, LuceneIndexDefinitionBuilder defnb) throws CommitFailedException {
        NodeBuilder nb = nodeStore.getRoot().builder();
        child(nb, getParentPath(indexPath)).setChildNode(getName(indexPath), defnb.build());
        merge(nb);
    }

    private void propertyUpdated(PropertyUpdateCallback callback, String indexPath, String nodePath, String propertyName,
                                 String value){
        callback.propertyUpdated(nodePath, propertyName, pd(indexPath, propertyName),
                null, createProperty(propertyName, value));
    }

    private PropertyIndexUpdateCallback newCallback(NodeBuilder builder, String indexPath) {
        return new PropertyIndexUpdateCallback(indexPath, child(builder, indexPath), builder.getNodeState(), clock);
    }

    private PropertyDefinition pd(String indexPath, String propName){
        NodeState root = nodeStore.getRoot();
        IndexDefinition defn = new IndexDefinition(root, getNode(root, indexPath), indexPath);
        return defn.getApplicableIndexingRule("nt:base").getConfig(propName);
    }

    private void merge(NodeBuilder nb) throws CommitFailedException {
        nodeStore.merge(nb, EmptyHook.INSTANCE, CommitInfo.EMPTY);
    }

    private void setAsyncCheckpoint(String lane, String checkpoint) throws CommitFailedException {
        NodeBuilder nb = nodeStore.getRoot().builder();
        nb.child(":async").setProperty(lane, checkpoint);
        merge(nb);
    }

    private void clearAsyncCheckpoint(String lane) throws CommitFailedException {
        NodeBuilder nb = nodeStore.getRoot().builder();
        nb.child(":async").removeProperty(lane);
        merge(nb);
    }

    private void setAsyncLaneState(String lane, String checkpoint, String isoDate) throws CommitFailedException {
        NodeBuilder nb = nodeStore.getRoot().builder();
        NodeBuilder async = nb.child(":async");
        async.setProperty(lane, checkpoint);
        async.setProperty(createProperty(lane + "-LastIndexedTo", isoDate, Type.DATE));
        merge(nb);
    }

    private List<String> query(String indexPath, String propertyName, String value) {
        NodeState root = nodeStore.getRoot();
        HybridPropertyIndexLookup lookup = new HybridPropertyIndexLookup(indexPath, getNode(root, indexPath));
        FilterImpl filter = FilterImpl.newTestInstance();
        Iterable<String> paths = lookup.query(filter, propertyName,   PropertyValues.newString(value));
        return ListUtils.toList(paths);
    }

    private class SimpleAsyncInfoService implements AsyncIndexInfoService {
        final Map<String, AsyncIndexInfo> infos = new HashMap<>();

        @Override
        public Iterable<String> getAsyncLanes() {
            return infos.keySet();
        }

        @Override
        public Iterable<String> getAsyncLanes(NodeState root) {
            throw new UnsupportedOperationException();
        }

        @Nullable
        @Override
        public AsyncIndexInfo getInfo(String name) {
            return infos.get(name);
        }

        @Nullable
        @Override
        public AsyncIndexInfo getInfo(String name, NodeState root) {
            return null;
        }

        @Override
        public Map<String, Long> getIndexedUptoPerLane() {
            Map<String, Long> result = new HashMap<>();
            for (AsyncIndexInfo info : infos.values()) {
                result.put(info.getName(), info.getLastIndexedTo());
            }
            return result;
        }

        @Override
        public Map<String, Long> getIndexedUptoPerLane(NodeState root) {
            return getIndexedUptoPerLane();
        }

        public void addInfo(String name, long lastIndexedTo) {
            String cp = nodeStore.checkpoint(TimeUnit.HOURS.toMillis(1));
            try {
                setAsyncCheckpoint(name, cp);
            } catch (CommitFailedException e) {
                throw new RuntimeException(e);
            }
            infos.put(name, new AsyncIndexInfo(name, lastIndexedTo, 0, false, null));
        }

        public void addInfoWithoutCheckpoint(String name, long lastIndexedTo) {
            infos.put(name, new AsyncIndexInfo(name, lastIndexedTo, 0, false, null));
        }
    }


}
