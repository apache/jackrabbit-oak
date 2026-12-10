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

import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.TYPE_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexConstants.TYPE_LUCENE;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROPERTY_INDEX;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_ASYNC_INDEXED_TO;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_AT;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_HEAD_BUCKET;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_PREVIOUS_BUCKET;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.simplePropertyIndex;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.uniquePropertyIndex;
import static org.apache.jackrabbit.oak.spi.state.NodeStateUtils.getNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.PropertyState;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.PathUtils;
import org.apache.jackrabbit.oak.commons.time.Stopwatch;
import org.apache.jackrabbit.oak.plugins.commit.AnnotatingConflictHandler;
import org.apache.jackrabbit.oak.plugins.commit.ConflictHook;
import org.apache.jackrabbit.oak.plugins.commit.ConflictValidatorProvider;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexInfoService;
import org.apache.jackrabbit.oak.plugins.index.IndexPathService;
import org.apache.jackrabbit.oak.plugins.index.IndexUtils;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexTracker;
import org.apache.jackrabbit.oak.plugins.index.lucene.internal.LuceneFeatureToggles;
import org.apache.jackrabbit.oak.plugins.index.property.RecursiveDelete;
import org.apache.jackrabbit.oak.plugins.index.search.BadIndexTracker;
import org.apache.jackrabbit.oak.spi.commit.CommitContext;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.CompositeEditorProvider;
import org.apache.jackrabbit.oak.spi.commit.CompositeHook;
import org.apache.jackrabbit.oak.spi.commit.EditorHook;
import org.apache.jackrabbit.oak.spi.commit.ResetCommitAttributeHook;
import org.apache.jackrabbit.oak.spi.commit.SimpleCommitContext;
import org.apache.jackrabbit.oak.spi.state.ChildNodeEntry;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStateUtils;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.stats.Clock;
import org.apache.jackrabbit.oak.stats.MeterStats;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.apache.jackrabbit.oak.stats.StatsOptions;
import org.apache.jackrabbit.oak.stats.TimerStats;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class PropertyIndexCleaner implements Runnable{
    private static final String ASYNC_NODE_NAME = ":async";

    private final Logger log = LoggerFactory.getLogger(getClass());
    private final NodeStore nodeStore;
    private final IndexPathService indexPathService;
    private final AsyncIndexInfoService asyncIndexInfoService;
    private UniqueIndexCleaner uniqueIndexCleaner = new UniqueIndexCleaner(TimeUnit.HOURS, 1);
    private volatile Map<String, Long> lastAsyncInfo = Collections.emptyMap();
    private volatile boolean hasRetentionPendingBuckets;

    private final TimerStats cleanupTime;
    private final MeterStats noopMeter;
    private boolean recursiveDelete;
    private Clock clock = Clock.SIMPLE;
    private long bucketRetentionMillis = DEFAULT_BUCKET_RETENTION_MILLIS;
    @Nullable
    private IndexTracker indexTracker;

    /**
     * Default minimum time a switched out bucket is kept, see {@link #setBucketRetentionTime(TimeUnit, long)}
     */
    public static final long DEFAULT_BUCKET_RETENTION_MILLIS = TimeUnit.MINUTES.toMillis(5);

    public PropertyIndexCleaner(NodeStore nodeStore, IndexPathService indexPathService,
                                AsyncIndexInfoService asyncIndexInfoService,
                                StatisticsProvider statsProvider) {
        this.nodeStore = requireNonNull(nodeStore);
        this.indexPathService = requireNonNull(indexPathService);
        this.asyncIndexInfoService = requireNonNull(asyncIndexInfoService);

        this.cleanupTime = statsProvider.getTimer("HYBRID_PROPERTY_CLEANER", StatsOptions.METRICS_ONLY);
        this.noopMeter = statsProvider.getMeter("HYBRID_PROPERTY_NOOP", StatsOptions.METRICS_ONLY);
    }

    @Override
    public void run() {
        try{
            performCleanup(false);
        } catch (Exception e) {
            log.warn("Cleanup run failed with error", e);
        }
    }

    /**
     * Perform some cleanup.
     *
     * @param paths the list of paths (comma separated)
     * @param batchSize the bach size
     * @param sleepPerBatch the number of milliseconds to sleep per batch
     * @param maxRemoveCount the maximum number of nodes to remove per path
     * @return the number of nodes removed
     */
    public int performCleanup(String paths, int batchSize, int sleepPerBatch, int maxRemoveCount) throws CommitFailedException {
        String[] list = paths.split(",");
        int numOfNodesDeleted = 0;
        for(String s : list) {
            log.info("Cleanup of {}", s);
            if (!NodeStateUtils.isHidden(PathUtils.getName(s))) {
                log.warn("Not a hidden node: {}", s);
                continue;
            }
            RecursiveDelete rd = new RecursiveDelete(nodeStore, createCommitHook(),
                    PropertyIndexCleaner::createCommitInfo);
            rd.setBatchSize(batchSize);
            rd.setSleepPerBatch(sleepPerBatch);
            rd.setMaxRemoveCount(maxRemoveCount);
            rd.run(singletonList(s));
            numOfNodesDeleted += rd.getNumRemoved();
        }
        return numOfNodesDeleted;
    }

    /**
     * Performs the cleanup run
     *
     * @param forceCleanup if true then clean up would attempted even if no change
     *                     is found in async indexer state
     */
    public CleanupStats performCleanup(boolean forceCleanup) throws CommitFailedException {
        CleanupStats stats = new CleanupStats();
        Stopwatch w = Stopwatch.createStarted();
        NodeState root = nodeStore.getRoot();
        Map<String, Long> asyncInfo = asyncIndexInfoService.getIndexedUptoPerLane(root);
        if (lastAsyncInfo.equals(asyncInfo) && !forceCleanup && !hasRetentionPendingBuckets) {
            log.debug("No change found in async state from last run {}. Skipping the run", asyncInfo);
            noopMeter.mark();
            return stats;
        }

        stats.cleanupPerformed = true;
        List<String> syncIndexes = getSyncIndexPaths(root);
        IndexInfo indexInfo = switchBucketsAndCollectIndexData(root, syncIndexes, asyncInfo, stats);

        purgeOldBuckets(indexInfo.oldBucketPaths, stats);
        purgeOldUniqueIndexEntries(indexInfo.uniqueIndexPaths, stats);
        lastAsyncInfo = asyncInfo;

        if (w.elapsed(TimeUnit.MINUTES) > 5) {
            log.info("Property index cleanup done in {}. {}", w, stats);
        } else {
            log.debug("Property index cleanup done in {}. {}", w, stats);
        }

        cleanupTime.update(w.elapsed(TimeUnit.NANOSECONDS), TimeUnit.NANOSECONDS);

        return stats;
    }

    /**
     * Specifies the threshold for created time such that only those entries
     * in unique indexes are purged which have
     *
     *     async indexer time - creation time &gt; threshold
     *
     * @param unit time unit
     * @param time time value in given unit
     */
    public void setCreatedTimeThreshold(TimeUnit unit, long time) {
        uniqueIndexCleaner = new UniqueIndexCleaner(unit, time);
    }


    /**
     * Sets the minimum time (on the cleaner's clock) a switched out bucket of a synchronous
     * property index is kept after async checkpoint coverage is verified, so that index trackers
     * across cluster nodes can pick up the async index update before the bucket is removed.
     *
     * @param unit time unit
     * @param time time value in given unit
     */
    public void setBucketRetentionTime(TimeUnit unit, long time) {
        requireNonNull(unit, "TimeUnit must not be null");
        if (time < 0) {
            log.warn("Invalid bucket retention time [{} {}], using default [{}] ms",
                    time, unit, DEFAULT_BUCKET_RETENTION_MILLIS);
            this.bucketRetentionMillis = DEFAULT_BUCKET_RETENTION_MILLIS;
        } else if (time == 0) {
            log.warn("Bucket retention time set to 0; switched out buckets will not be retained for remote index tracker refresh after async coverage");
            this.bucketRetentionMillis = 0;
        } else {
            this.bucketRetentionMillis = unit.toMillis(time);
        }
    }

    public long getBucketRetentionMillis() {
        return bucketRetentionMillis;
    }

    public void setIndexTracker(@Nullable IndexTracker indexTracker) {
        this.indexTracker = indexTracker;
    }

    void setClock(Clock clock) {
        this.clock = requireNonNull(clock);
    }

    public boolean isRecursiveDelete() {
        return recursiveDelete;
    }

    public void setRecursiveDelete(boolean recursiveDelete) {
        this.recursiveDelete = recursiveDelete;
    }

    List<String> getSyncIndexPaths() {
        return getSyncIndexPaths(nodeStore.getRoot());
    }

    private List<String> getSyncIndexPaths(NodeState root) {
        List<String> indexPaths = new ArrayList<>();
        for (String indexPath : indexPathService.getIndexPaths()) {
            NodeState idx = getNode(root, indexPath);
            if (TYPE_LUCENE.equals(idx.getString(TYPE_PROPERTY_NAME))
                    && idx.hasChildNode(PROPERTY_INDEX)) {
                indexPaths.add(indexPath);
            }
        }
        return indexPaths;
    }

    private IndexInfo switchBucketsAndCollectIndexData(NodeState root, List<String> indexPaths,
                                                       Map<String, Long> asyncInfo, CleanupStats stats)
            throws CommitFailedException {
        IndexInfo indexInfo = new IndexInfo();
        NodeBuilder builder = root.builder();
        Map<String, NodeState> checkpointRoots = new HashMap<>();
        Map<String, Long> trackerAsyncInfo = null;

        boolean modified = false;
        boolean retentionPending = false;
        boolean retainBuckets = LuceneFeatureToggles.FT_OAK_12574_ENABLE.get();
        for (String indexPath : indexPaths) {
            NodeState idx = getNode(root, indexPath);
            NodeBuilder idxb = child(builder, indexPath);
            String laneName = IndexUtils.getAsyncLaneName(idx, indexPath);
            Long lastIndexedTo = asyncInfo.get(laneName);

            if (lastIndexedTo == null) {
                log.warn("Not able to determine async index info for lane {}. " +
                        "Known lanes {}", laneName, asyncInfo.keySet());
                continue;
            }

            NodeState propertyIndexNode = idx.getChildNode(PROPERTY_INDEX);
            NodeBuilder propIndexNodeBuilder = idxb.getChildNode(PROPERTY_INDEX);

            for (ChildNodeEntry cne : propertyIndexNode.getChildNodeEntries()) {
                NodeState propIdxState = cne.getNodeState();
                String propName = cne.getName();
                if (simplePropertyIndex(propIdxState)) {
                    NodeBuilder propIdx = propIndexNodeBuilder.getChildNode(propName);
                    BucketSwitcher bs;
                    if (retainBuckets) {
                        if (trackerAsyncInfo == null && indexTracker != null) {
                            trackerAsyncInfo = asyncIndexInfoService.getIndexedUptoPerLane(indexTracker.getRoot());
                        }
                        boolean checkpointCoversPrevious = isPreviousCoveredByCheckpoint(
                                root, checkpointRoots, laneName, lastIndexedTo, indexPath, propName, propIdxState);
                        Long trackerIndexedTo = getTrackerIndexedTo(trackerAsyncInfo, indexPath, laneName);
                        bs = new BucketSwitcher(propIdx, clock.getTime(), bucketRetentionMillis,
                                checkpointCoversPrevious, trackerIndexedTo);
                    } else {
                        bs = new BucketSwitcher(propIdx);
                    }

                    modified |= bs.switchBucket(lastIndexedTo);
                    retentionPending |= bs.isRetentionPending();

                    for (String bucketName : bs.getOldBuckets()) {
                        String bucketPath = PathUtils.concat(indexPath, PROPERTY_INDEX, propName, bucketName);
                        indexInfo.oldBucketPaths.add(bucketPath);
                        stats.purgedIndexPaths.add(indexPath);
                    }
                } else if (uniquePropertyIndex(propIdxState)) {
                    String indexNodePath = PathUtils.concat(indexPath, PROPERTY_INDEX, propName);
                    indexInfo.uniqueIndexPaths.put(indexNodePath, lastIndexedTo);
                }
            }
        }

        if (modified) {
            merge(builder);
        }
        this.hasRetentionPendingBuckets = retentionPending;
        return indexInfo;
    }

    private boolean isPreviousCoveredByCheckpoint(NodeState root, Map<String, NodeState> checkpointRoots,
                                                  String laneName, long lastIndexedTo, String indexPath,
                                                  String propName, NodeState propIdxState) {
        String previous = propIdxState.getString(PROP_PREVIOUS_BUCKET);
        if (previous == null) {
            return true;
        }
        NodeState previousState = propIdxState.getChildNode(previous);
        PropertyState coveredAt = previousState.getProperty(PROP_COVERED_AT);
        PropertyState coveredIndexedTo = previousState.getProperty(PROP_COVERED_ASYNC_INDEXED_TO);
        if (coveredAt != null && (coveredIndexedTo == null || coveredIndexedTo.getValue(Type.LONG) <= lastIndexedTo)) {
            return true;
        }

        NodeState async = root.getChildNode(ASYNC_NODE_NAME);
        String checkpoint = async.getString(laneName);
        if (checkpoint == null) {
            log.debug("Async checkpoint property missing for lane [{}]; retaining previous bucket [{}] of [{}]",
                    laneName, previous, indexPath);
            return false;
        }

        NodeState cpRoot;
        if (checkpointRoots.containsKey(laneName)) {
            cpRoot = checkpointRoots.get(laneName);
        } else {
            cpRoot = nodeStore.retrieve(checkpoint);
            checkpointRoots.put(laneName, cpRoot);
        }
        if (cpRoot == null) {
            return false;
        }

        NodeState cpPropIdx = getNode(cpRoot, PathUtils.concat(indexPath, PROPERTY_INDEX, propName));
        long cpHeadBucket = parseBucketNumber(cpPropIdx.getString(PROP_HEAD_BUCKET));
        long previousBucket = parseBucketNumber(previous);
        return cpHeadBucket >= 0 && previousBucket >= 0 && cpHeadBucket > previousBucket;
    }

    @Nullable
    private Long getTrackerIndexedTo(@Nullable Map<String, Long> trackerAsyncInfo, String indexPath, String laneName) {
        if (indexTracker == null || trackerAsyncInfo == null) {
            return null;
        }
        BadIndexTracker bad = indexTracker.getBadIndexTracker();
        if (bad.getBadPersistedIndexPaths().contains(indexPath)) {
            return -1L;
        }
        Long indexedTo = trackerAsyncInfo.get(laneName);
        return indexedTo != null ? indexedTo : -1L;
    }

    private static long parseBucketNumber(@Nullable String bucketName) {
        if (bucketName == null) {
            return -1L;
        }
        try {
            return Long.parseLong(bucketName);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    private void purgeOldBuckets(List<String> bucketPaths, CleanupStats stats) throws CommitFailedException {
        if (bucketPaths.isEmpty()) {
            return;
        }

        if (recursiveDelete) {
            RecursiveDelete rd = new RecursiveDelete(nodeStore, createCommitHook(),
                    PropertyIndexCleaner::createCommitInfo);
            rd.run(bucketPaths);
            stats.numOfNodesDeleted += rd.getNumRemoved();
        } else {
            NodeState root = nodeStore.getRoot();
            NodeBuilder builder = root.builder();

            for (String path : bucketPaths) {
                NodeBuilder bucket = child(builder, path);
                bucket.remove();
            }

            merge(builder);
        }
        stats.purgedBucketCount = bucketPaths.size();
    }

    private void purgeOldUniqueIndexEntries(Map<String, Long> asyncInfo, CleanupStats stats) throws CommitFailedException {
        NodeState root = nodeStore.getRoot();
        NodeBuilder builder = root.builder();

        for (Map.Entry<String, Long> e : asyncInfo.entrySet()) {
            String indexNodePath = e.getKey();
            NodeBuilder idxb = child(builder, indexNodePath);
            int removalCount = uniqueIndexCleaner.clean(idxb, e.getValue());
            if (removalCount > 0) {
                stats.purgedIndexPaths.add(PathUtils.getAncestorPath(indexNodePath, 2));
                log.debug("Removed [{}] entries from [{}]", removalCount, indexNodePath);
            }
            stats.uniqueIndexEntryRemovalCount += removalCount;
        }

        if (stats.uniqueIndexEntryRemovalCount > 0) {
            merge(builder);
        }
    }

    private void merge(NodeBuilder builder) throws CommitFailedException {
        //TODO Configure validator
        CompositeHook hooks = createCommitHook();
        nodeStore.merge(builder, hooks, createCommitInfo());
    }

    private CompositeHook createCommitHook() {
        return new CompositeHook(
                    ResetCommitAttributeHook.INSTANCE,
                    new ConflictHook(new AnnotatingConflictHandler()),
                    new EditorHook(CompositeEditorProvider.compose(singletonList(new ConflictValidatorProvider())))
            );
    }

    private static CommitInfo createCommitInfo() {
        Map<String, Object> info = Map.of(CommitContext.NAME, new SimpleCommitContext());
        return new CommitInfo(CommitInfo.OAK_UNKNOWN, CommitInfo.OAK_UNKNOWN, info);
    }

    private static NodeBuilder child(NodeBuilder nb, String path) {
        for (String name : PathUtils.elements(requireNonNull(path))) {
            //Use getChildNode to avoid creating new entries by default
            nb = nb.getChildNode(name);
        }
        return nb;
    }

    private static final class IndexInfo {
        final List<String> oldBucketPaths = new ArrayList<>();

        /* indexPath, lastIndexedTo */
        final Map<String, Long> uniqueIndexPaths = new HashMap<>();
    }

    public static class CleanupStats {
        public int uniqueIndexEntryRemovalCount;
        public int purgedBucketCount;
        public Set<String> purgedIndexPaths = new HashSet<>();
        public boolean cleanupPerformed;
        public int numOfNodesDeleted;

        @Override
        public String toString() {
            String nodeCountMsg = numOfNodesDeleted > 0 ? String.format("(%d nodes)", numOfNodesDeleted) : "";
            return String.format("Removed %d index buckets %s, %d unique index entries " +
                    "from indexes %s", purgedBucketCount, nodeCountMsg, uniqueIndexEntryRemovalCount, purgedIndexPaths);
        }
    }
}
