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

import static java.util.Objects.requireNonNull;
import static org.apache.jackrabbit.oak.api.Type.BOOLEAN;
import static org.apache.jackrabbit.oak.commons.PathUtils.concat;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.ASYNC_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.ASYNC_REINDEX_VALUE;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEXING_MODE_NRT;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEXING_MODE_SYNC;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEX_DEFINITIONS_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.REINDEX_ASYNC_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.REINDEX_COUNT;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.REINDEX_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.TYPE_DISABLED;
import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.TYPE_PROPERTY_NAME;
import static org.apache.jackrabbit.oak.plugins.index.IndexUtils.getAsyncLaneName;
import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.MISSING_NODE;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.jackrabbit.JcrConstants;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.PropertyState;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.PathUtils;
import org.apache.jackrabbit.oak.commons.collections.IterableUtils;
import org.apache.jackrabbit.oak.commons.collections.SetUtils;
import org.apache.jackrabbit.oak.plugins.index.IndexCommitCallback.IndexProgress;
import org.apache.jackrabbit.oak.plugins.index.NodeTraversalCallback.PathSource;
import org.apache.jackrabbit.oak.plugins.index.diff.DiffIndex;
import org.apache.jackrabbit.oak.plugins.index.diff.DiffIndexMerger;
import org.apache.jackrabbit.oak.plugins.index.progress.IndexingProgressReporter;
import org.apache.jackrabbit.oak.plugins.index.progress.NodeCountEstimator;
import org.apache.jackrabbit.oak.plugins.index.progress.TraversalRateEstimator;
import org.apache.jackrabbit.oak.plugins.index.upgrade.IndexDisabler;
import org.apache.jackrabbit.oak.spi.commit.CommitContext;
import org.apache.jackrabbit.oak.spi.commit.CommitHook;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.CompositeEditor;
import org.apache.jackrabbit.oak.spi.commit.Editor;
import org.apache.jackrabbit.oak.spi.commit.EditorDiff;
import org.apache.jackrabbit.oak.spi.commit.VisibleEditor;
import org.apache.jackrabbit.oak.spi.state.ChildNodeEntry;
import org.apache.jackrabbit.oak.spi.state.DefaultNodeStateDiff;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.core.ContentRepositoryImpl;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStateUtils;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.spi.state.ReadOnlyBuilder;
import org.apache.jackrabbit.util.ISO8601;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IndexUpdate implements Editor, PathSource {

    private static final Logger log = LoggerFactory.getLogger(IndexUpdate.class);

    private static final String TYPE_ELASTICSEARCH = "elasticsearch";

    //This is used so that wrong index definitions are sparsely logged. After every 1000 indexing cycles, index definitions
    // with wrong nodetype will be logged.
    public static final long INDEX_JCR_TYPE_INVALID_LOG_LIMITER = Long.parseLong(System.getProperty("oak.indexer.indexJcrTypeInvalidLogLimiter", "1000"));

    // Initial value is set at indexJcrTypeInvalidLogLimiter so that first logging start on first cycle/update itself.
    // This counter is cyclically incremented till indexJcrTypeInvalidLogLimiter and then reset to 0
    private static volatile long cyclicExecutionCount = INDEX_JCR_TYPE_INVALID_LOG_LIMITER;

    // Warnings about missing index providers are rate limited, so the log file is not filled with them.
    // this is the last time such a message was logged (if any).
    private static final AtomicLong lastMissingProviderMessageTime = new AtomicLong();

    // Names of diff index nodes (e.g. "diff.index", "diff.index.optimizer") for which a
    // detection message has already been logged in this JVM. They legitimately use
    // jcr:primaryType=nt:unstructured, so their presence is reported once at INFO.
    private static final Set<String> diffIndexesDetected = ConcurrentHashMap.newKeySet();

    static void resetDiffIndexesDetectedForTest() {
        diffIndexesDetected.clear();
    }

    /**
     * <p>
     * The value of this flag determines the behavior of the IndexUpdate when
     * dealing with {@code reindex} flags.
     * <p>
     * If {@code false} (default value), the indexer will start reindexing
     * immediately in the current thread, blocking a commit until this operation
     * is done.
     * <p>
     * If {@code true}, the indexer will ignore the flag, therefore ignoring any
     * reindex requests.
     * <p>
     * This is only provided as a support tool (see OAK-3505) so it should be
     * used with extreme caution!
     */
    static final boolean IGNORE_REINDEX_FLAGS = Boolean
            .getBoolean("oak.indexUpdate.ignoreReindexFlags");

    static {
        if (IGNORE_REINDEX_FLAGS) {
            log.warn("Reindexing is disabled by configuration. This value is configurable via the 'oak.indexUpdate.ignoreReindexFlags' system property.");
        }
    }

    private final NodeStore store;

    private final IndexUpdateRootState rootState;

    private final NodeBuilder builder;

    /** Parent updater, or {@code null} if this is the root updater. */
    private final IndexUpdate parent;

    /** Name of this node, or {@code null} for the root node. */
    private final String name;

    /** Path of this editor, built lazily in {@link #getPath()}. */
    private String path;

    /**
     * Editors for indexes that will be normally updated.
     */
    private final List<Editor> editors = new ArrayList<>();

    /**
     * Editors for indexes that need to be re-indexed.
     */
    private final Map<String, Editor> reindex = new HashMap<>();

    public IndexUpdate(
            IndexEditorProvider provider, String async,
            NodeState root, NodeBuilder builder,
            IndexUpdateCallback updateCallback) {
        this(provider, async, root, builder, updateCallback, CommitInfo.EMPTY);
    }

    public IndexUpdate(
            IndexEditorProvider provider, String async,
            NodeState root, NodeBuilder builder,
            IndexUpdateCallback updateCallback, CommitInfo commitInfo) {
        this(provider, async, root, builder, updateCallback, NodeTraversalCallback.NOOP, commitInfo, CorruptIndexHandler.NOOP);
    }

    public IndexUpdate(
            IndexEditorProvider provider, String async,
            NodeState root, NodeBuilder builder,
            IndexUpdateCallback updateCallback, NodeTraversalCallback traversalCallback,
            CommitInfo commitInfo, CorruptIndexHandler corruptIndexHandler) {
        this(provider, async, root, builder, updateCallback, traversalCallback, commitInfo, corruptIndexHandler, null);
    }

    public IndexUpdate(
            IndexEditorProvider provider, String async,
            NodeState root, NodeBuilder builder,
            IndexUpdateCallback updateCallback, NodeTraversalCallback traversalCallback,
            CommitInfo commitInfo, CorruptIndexHandler corruptIndexHandler,
            @Nullable NodeStore store) {
        this.store = store;
        this.parent = null;
        this.name = null;
        this.path = "/";
        this.rootState = new IndexUpdateRootState(provider, async, root, builder, updateCallback, traversalCallback, commitInfo, corruptIndexHandler);
        this.builder = requireNonNull(builder);
    }

    private IndexUpdate(IndexUpdate parent, String name) {
        this.store = parent.store;
        this.parent = requireNonNull(parent);
        this.name = name;
        this.rootState = parent.rootState;
        this.builder = parent.builder.getChildNode(requireNonNull(name));
    }

    @Override
    public void enter(NodeState before, NodeState after)
            throws CommitFailedException {
        rootState.nodeRead(this);
        if (parent == null) {
            // authorize all oak:index changes of the commit before any (ancestor) index editor is created
            authorizeIndexDefinitionChanges(before, after);
        }
        collectIndexEditors(builder.getChildNode(INDEX_DEFINITIONS_NAME), before);

        if (!reindex.isEmpty()) {
            log.info("Reindexing will be performed for following indexes: {}",
                    reindex.keySet());
            rootState.progressReporter.reindexingTraversalStart(getPath());
        }

        // no-op when reindex is empty
        CommitFailedException exception = EditorDiff.process(
                VisibleEditor.wrap(wrapProgress(CompositeEditor.compose(List.copyOf(reindex.values())))),
                MISSING_NODE,
                after);
        rootState.progressReporter.reindexingTraversalEnd();
        if (exception != null) {
            throw exception;
        }

        for (Editor editor : editors) {
            editor.enter(before, after);
        }
    }

    public boolean isReindexingPerformed() {
        return !getReindexStats().isEmpty();
    }

    public List<String> getReindexStats() {
        return rootState.progressReporter.getReindexStats();
    }

    public Set<String> getUpdatedIndexPaths() {
        return rootState.progressReporter.getUpdatedIndexPaths();
    }

    public void setTraversalRateEstimator(TraversalRateEstimator estimator) {
        rootState.progressReporter.setTraversalRateEstimator(estimator);
    }

    public void setNodeCountEstimator(NodeCountEstimator nodeCountEstimator) {
        rootState.progressReporter.setNodeCountEstimator(nodeCountEstimator);
    }

    public String getIndexingStats() {
        return rootState.getIndexingStats();
    }

    public void setIgnoreReindexFlags(boolean ignoreReindexFlag) {
        rootState.setIgnoreReindexFlags(ignoreReindexFlag);
    }

    /**
     * Enables recording of index definition changes (see OAK-12458). Only
     * supported for synchronous index updates, where the committing user is known.
     * Must be called on the root editor, before the diff is processed.
     */
    void setIndexDefinitionAuditEnabled(boolean enabled) {
        IndexDefinitionAudit audit = null;
        if (enabled && !rootState.isAsync()) {
            audit = new IndexDefinitionAudit(rootState.commitInfo, builder,
                    IndexDefinitionAudit.MAX_ENTRIES, IndexDefinitionAudit.MAX_DELETED);
        }
        rootState.indexDefinitionAudit = audit;
    }

    private boolean shouldReindex(NodeBuilder definition, NodeState before, String name) {
        PropertyState type = definition.getProperty(TYPE_PROPERTY_NAME);

        // Do not attempt reindex of indexes with no type or disabled
        if (type == null || TYPE_DISABLED.equals(type.getValue(Type.STRING))) {
            return false;
        }

        // Async indexes are not considered for reindexing for sync indexing
        // Skip this check for elastic index
        // TODO : See if the check to skip elastic can be handled in a better way - maybe move isMatchingIndexNode to IndexDefinition ?
        if (!TYPE_ELASTICSEARCH.equals(type.getValue(Type.STRING)) && !isMatchingIndexMode(definition)) {
            return false;
        }

        PropertyState ps = definition.getProperty(REINDEX_PROPERTY_NAME);
        if (ps != null && ps.getValue(BOOLEAN)) {
            return !rootState.ignoreReindexFlags;
        }
        // reindex in the case this is a new node, even though the reindex flag
        // might be set to 'false' (possible via content import).
        // However, if its already indexed i.e. has some hidden nodes (containing hidden data)
        // then no need to reindex

        // WARNING: If there is _any_ hidden node, then it is assumed that
        // no reindex is needed. Even if the hidden node is completely unrelated
        // and doesn't contain index data (for example the node ":status").
        // See also OAK-7991.
        boolean result = !before.getChildNode(INDEX_DEFINITIONS_NAME).hasChildNode(name) && !hasAnyHiddenNodes(definition);
        // See OAK-9449
        // In case of elasticsearch, indexed data is stored remotely and not under hidden nodes, so in case of OutOfBand
        // indexing during content import, there is no hidden node created for elastic (not even :status)
        // So, we log a warning and return false to avoid unnecessary reindexing. The warning is  displayed only if
        // someone added the new index node and forgot to add
        // the reindex flag, in case OutOfBand Indexing has been performed, warning can be ignored.
        // Also, in case the new elastic node has been added with reindex = true , this method would have already returned true
        if (result && TYPE_ELASTICSEARCH.equals((type.getValue(Type.STRING)))) {
            log.warn("Found a new elastic index node [{}]. Please set the reindex flag = true to initiate reindexing." +
                    "Please ignore if OutOfBand Reindexing has already been performed.", name);
            return false;
        } else if (result) {
            log.info("Found a new index node [{}]. Reindexing is requested", name);
        }
        return result;
    }

    private static boolean hasAnyHiddenNodes(NodeBuilder builder) {
        for (String name : builder.getChildNodeNames()) {
            if (NodeStateUtils.isHidden(name)) {
                NodeBuilder childNode = builder.getChildNode(name);
                if (childNode.getBoolean(IndexConstants.REINDEX_RETAIN)) {
                    continue;
                }
                return true;
            }
        }
        return false;
    }

    private void applyDiffIndexChanges(String path, NodeBuilder definitions) {
        if (rootState.diffIndexApplied.add(path)) {
            DiffIndex.applyDiffIndexChanges(store, definitions);
        }
    }

    /**
     * Early index authorization: first validates the unexpanded commit (so unauthorized callers cannot
     * trigger diff index expansion), then applies diff index changes and re-validates the expanded state.
     * Deleting an ancestor of an {@code oak:index} node is intentionally not detected: deleted subtrees
     * create no index editors.
     * <p>
     * Cost: with the pre-flight registered (the default for session commits) every commit pays one
     * extra diff walk to detect {@code oak:index} changes; added subtrees are walked via their child
     * entries. Only when {@code oak:index} changed is the full commit diff validated (and again after
     * diff index expansion), in addition to the final validation.
     */
    private void authorizeIndexDefinitionChanges(NodeState before, NodeState after) throws CommitFailedException {
        CommitHook preflight = rootState.indexAuthPreflight;
        if (preflight == null) {
            return;
        }
        rootState.indexAuthPreflight = null;
        Set<String> changed = new LinkedHashSet<>();
        collectChangedIndexDefinitions(before, after, new ArrayList<>(), changed);
        if (changed.isEmpty()) {
            return;
        }
        preflight.processCommit(before, after, rootState.commitInfo);
        boolean expanded = false;
        for (String changedPath : changed) {
            NodeBuilder parentBuilder = builder;
            for (String element : PathUtils.elements(changedPath)) {
                parentBuilder = parentBuilder.getChildNode(element);
            }
            if (!parentBuilder.exists() || !parentBuilder.hasChildNode(INDEX_DEFINITIONS_NAME)) {
                continue;
            }
            NodeBuilder definitions = parentBuilder.getChildNode(INDEX_DEFINITIONS_NAME);
            if (shouldApplyDiffIndex(definitions)) {
                NodeState previous = definitions.getNodeState();
                applyDiffIndexChanges(changedPath, definitions);
                if (!previous.equals(definitions.getNodeState())) {
                    expanded = true;
                }
            }
        }
        if (expanded) {
            preflight.processCommit(before, builder.getNodeState(), rootState.commitInfo);
        }
    }

    /**
     * Collects the paths of all nodes whose {@code oak:index} child was added, changed or directly
     * deleted anywhere in the non-hidden subtree (including beneath {@code oak:index}); deleted subtrees
     * are not inspected, since they create no index editors.
     */
    private static void collectChangedIndexDefinitions(NodeState before, NodeState after, List<String> segments,
            Set<String> changed) {
        after.compareAgainstBaseState(before, new DefaultNodeStateDiff() {
            @Override
            public boolean childNodeAdded(String name, NodeState added) {
                if (NodeStateUtils.isHidden(name)) {
                    return true;
                }
                if (INDEX_DEFINITIONS_NAME.equals(name)) {
                    changed.add(toPath(segments));
                }
                segments.add(name);
                collectAddedIndexDefinitions(added, segments, changed);
                segments.remove(segments.size() - 1);
                return true;
            }

            @Override
            public boolean childNodeChanged(String name, NodeState b, NodeState a) {
                if (NodeStateUtils.isHidden(name)) {
                    return true;
                }
                if (INDEX_DEFINITIONS_NAME.equals(name)) {
                    changed.add(toPath(segments));
                }
                segments.add(name);
                collectChangedIndexDefinitions(b, a, segments, changed);
                segments.remove(segments.size() - 1);
                return true;
            }

            @Override
            public boolean childNodeDeleted(String name, NodeState deleted) {
                if (INDEX_DEFINITIONS_NAME.equals(name)) {
                    changed.add(toPath(segments));
                }
                return true;
            }
        });
    }

    /**
     * Walks a newly added subtree directly over its child entries (no diff against MISSING_NODE).
     */
    private static void collectAddedIndexDefinitions(NodeState added, List<String> segments, Set<String> changed) {
        if (added.getChildNodeCount(1) == 0) {
            return;
        }
        for (ChildNodeEntry entry : added.getChildNodeEntries()) {
            String name = entry.getName();
            if (NodeStateUtils.isHidden(name)) {
                continue;
            }
            if (INDEX_DEFINITIONS_NAME.equals(name)) {
                changed.add(toPath(segments));
            }
            segments.add(name);
            collectAddedIndexDefinitions(entry.getNodeState(), segments, changed);
            segments.remove(segments.size() - 1);
        }
    }

    private static String toPath(List<String> segments) {
        if (segments.isEmpty()) {
            return "/";
        }
        StringBuilder sb = new StringBuilder();
        for (String segment : segments) {
            sb.append('/').append(segment);
        }
        return sb.toString();
    }

    private boolean shouldApplyDiffIndex(NodeBuilder definitions) {
        return rootState.async == null
                && definitions.hasChildNode(DiffIndexMerger.DIFF_INDEX)
                && "disabled".equals(definitions.getChildNode(DiffIndexMerger.DIFF_INDEX).getString("type"));
    }

    private void collectIndexEditors(NodeBuilder definitions, NodeState before) throws CommitFailedException {
        if (shouldApplyDiffIndex(definitions)) {
            applyDiffIndexChanges(getPath(), definitions);
        }
        // audit before the changes done by the index update itself (reindex flag reset,
        // disabling superseded indexes, ...): only changes done by the user are recorded
        if (rootState.indexDefinitionAudit != null) {
            String definitionsPath = concat(getPath(), INDEX_DEFINITIONS_NAME);
            try {
                rootState.indexDefinitionAudit.audit(definitionsPath,
                        before.getChildNode(INDEX_DEFINITIONS_NAME), definitions);
            } catch (RuntimeException e) {
                // the audit must not prevent the change itself
                log.warn("Failed to record the index definition changes below {}", definitionsPath, e);
            }
        }
        for (String name : definitions.getChildNodeNames()) {
            NodeBuilder definition = definitions.getChildNode(name);
            if (isIncluded(rootState.async, definition)) {
                String type = definition.getString(TYPE_PROPERTY_NAME);
                String primaryType = definition.getName(JcrConstants.JCR_PRIMARYTYPE);
                if (type == null) {
                    // probably not an index def
                    continue;
                }
                /*
                 Log a warning after every indexJcrTypeInvalidLogLimiter cycles of indexer where nodeState changed.
                 and skip further execution for invalid nodetype of index definition.
                 */
                if (!IndexConstants.INDEX_DEFINITIONS_NODE_TYPE.equals(primaryType)) {
                    if (DiffIndexMerger.DIFF_INDEX.equals(name)
                            || DiffIndexMerger.DIFF_INDEX_OPTIMIZER.equals(name)) {
                        if (diffIndexesDetected.add(name)) {
                            log.info("index {} is detected", name);
                        }
                        continue;
                    }
                    // It is a cyclic counter which reset back to 0 after INDEX_JCR_TYPE_INVALID_LOG_LIMITER
                    // This is to sparsely log this warning.
                    if ((cyclicExecutionCount >= INDEX_JCR_TYPE_INVALID_LOG_LIMITER)) {
                        log.warn("jcr:primaryType of index {} should be {} instead of {}", name, IndexConstants.INDEX_DEFINITIONS_NODE_TYPE, primaryType);
                        cyclicExecutionCount = 0;
                    }
                    cyclicExecutionCount++;
                    continue;
                }

                boolean shouldReindex = shouldReindex(definition, before, name);
                String indexPath = getIndexPath(getPath(), name);
                if (definition.hasProperty(IndexConstants.CORRUPT_PROPERTY_NAME) && !shouldReindex) {
                    String corruptSince = definition.getProperty(IndexConstants.CORRUPT_PROPERTY_NAME).getValue(Type.DATE);
                    rootState.corruptIndexHandler.skippingCorruptIndex(rootState.async, indexPath, ISO8601.parse(corruptSince));
                    continue;
                }

                Editor editor = null;
                try {
                    editor = rootState.provider.getIndexEditor(type, definition, rootState.root,
                            rootState.newCallback(indexPath, shouldReindex, getEstimatedCount(definition)));
                } catch (IllegalStateException e) {
                    // This will be caught here in case there is any config related error in the index definition
                    // where multiple values are assigned to a property that is supposed to be single valued
                    // We log an error message here and continue - this way the bad index defintion is ignored and doesn't block the async index update
                    log.error("Unable to get Index Editor for index at {} . Please correct the index definition " +
                            "and reindex after correction. Additional Info : {}", indexPath, e.getMessage(), e);
                    continue;
                }
                if (editor == null) {
                    // if this isn't an async cycle AND definition has "async" property
                    // (and implicitly isIncluded method allows async def in non-async cycle only for nrt/sync defs)
                    // then we don't need to handle missing handler
                    if (definition.hasProperty(ASYNC_PROPERTY_NAME) && rootState.async == null) {
                        if (!TYPE_DISABLED.equals(type)) {
                            long silenceMessagesSeconds = 60;
                            long silenceMessagesNanos = silenceMessagesSeconds * 1_000_000_000;
                            long now = System.nanoTime();
                            long last = lastMissingProviderMessageTime.get();
                            if (now > last + silenceMessagesNanos
                                    && lastMissingProviderMessageTime.compareAndSet(last, now)) {
                                log.warn("Missing provider for nrt/sync index: {}. " +
                                        "Please note, it means that index data should be trusted only after this index " +
                                        "is processed in an async indexing cycle. " +
                                        "This message is silenced for {} seconds.", indexPath, silenceMessagesSeconds);
                            }
                        }
                    } else {
                        rootState.missingProvider.onMissingIndex(type, definition, indexPath);
                    }
                } else if (shouldReindex) {
                    if (definition.getBoolean(REINDEX_ASYNC_PROPERTY_NAME)
                            && definition.getString(ASYNC_PROPERTY_NAME) == null) {
                        // switch index to an async update mode
                        definition.setProperty(ASYNC_PROPERTY_NAME,
                                ASYNC_REINDEX_VALUE);
                    } else {
                        definition.setProperty(REINDEX_PROPERTY_NAME, false);
                        incrementReIndexCount(definition);
                        removeIndexState(definition);

                        clearCorruptFlag(definition, indexPath);
                        reindex.put(concat(getPath(), INDEX_DEFINITIONS_NAME, name), editor);
                    }

                    rootState.indexDisabler.markDisableFlagIfRequired(indexPath, definition);
                } else {
                    // not async index OR we're indexing in async mode
                    if (getAsyncLaneName(definition.getNodeState(), indexPath) == null || rootState.async != null) {
                        rootState.indexDisabler.disableOldIndexes(indexPath, definition);
                    }
                    editors.add(editor);
                }
            }
        }
    }

    private void removeIndexState(NodeBuilder definition) {
        // as we don't know the index content node name
        // beforehand, we'll remove all child nodes
        for (String rm : definition.getChildNodeNames()) {
            if (NodeStateUtils.isHidden(rm)) {
                NodeBuilder childNode = definition.getChildNode(rm);
                if (!childNode.getBoolean(IndexConstants.REINDEX_RETAIN)) {
                    NodeBuilder child = definition.getChildNode(rm);
                    if (child instanceof ReadOnlyBuilder) {
                        log.debug("Preserve read-only child node on reindex: " + rm);
                    } else {
                        child.remove();
                    }
                }
            }
        }
    }

    private long getEstimatedCount(NodeBuilder indexDefinition) {
        //TODO Implement the estimate
        return -1;
    }

    static boolean isIncluded(String asyncRef, NodeBuilder definition) {
        if (definition.hasProperty(ASYNC_PROPERTY_NAME)) {
            PropertyState p = definition.getProperty(ASYNC_PROPERTY_NAME);
            Iterable<String> opt = p.getValue(Type.STRINGS);
            if (asyncRef == null) {
                // sync index job, accept synonyms
                return IterableUtils.contains(opt, INDEXING_MODE_NRT) || IterableUtils.contains(opt, INDEXING_MODE_SYNC);
            } else {
                return IterableUtils.contains(opt, asyncRef);
            }
        } else {
            return asyncRef == null;
        }
    }

    /**
     * Determines if the current indexing mode matches with the IndexUpdate mode.
     * For this match it only considers indexes either as
     * <ul>
     *     <li>sync - Index definition does not have async property defined</li>
     *     <li>async - Index definition has async property defined. It does not matter what its value is</li>
     * </ul>
     *
     * <p>Same applies for IndexUpdate also.
     *
     * <p>Note that this differs from #isIncluded which also considers the value of <code>async</code>
     * property to determine if the index should be selected for current IndexUpdate run.
     */
    private boolean isMatchingIndexMode(NodeBuilder definition) {
        boolean async = definition.hasProperty(ASYNC_PROPERTY_NAME);
        //Either
        // 1. async index and async index update
        // 2. non async i.e. sync index and sync index update
        return async == rootState.isAsync();
    }

    private void incrementReIndexCount(NodeBuilder definition) {
        long count = 0;
        if (definition.hasProperty(REINDEX_COUNT)) {
            count = definition.getProperty(REINDEX_COUNT).getValue(Type.LONG);
        }
        definition.setProperty(REINDEX_COUNT, count + 1);
    }

    /**
     * Returns the path of this node, building it lazily when first requested.
     */
    @Override
    public String getPath() {
        if (path == null) {
            path = concat(parent.getPath(), name);
        }
        return path;
    }

    @Override
    public void leave(NodeState before, NodeState after)
            throws CommitFailedException {
        for (Editor editor : editors) {
            editor.leave(before, after);
        }

        if (parent == null) {
            rootState.progressReporter.logReport();
        }
    }

    @Override
    public void propertyAdded(PropertyState after)
            throws CommitFailedException {
        rootState.propertyChanged(after.getName());
        for (Editor editor : editors) {
            editor.propertyAdded(after);
        }
    }

    @Override
    public void propertyChanged(PropertyState before, PropertyState after)
            throws CommitFailedException {
        rootState.propertyChanged(before.getName());
        for (Editor editor : editors) {
            editor.propertyChanged(before, after);
        }
    }

    @Override
    public void propertyDeleted(PropertyState before)
            throws CommitFailedException {
        rootState.propertyChanged(before.getName());
        for (Editor editor : editors) {
            editor.propertyDeleted(before);
        }
    }

    @Override @NotNull
    public Editor childNodeAdded(String name, NodeState after)
            throws CommitFailedException {
        List<Editor> children = new ArrayList<>(1 + editors.size());
        children.add(new IndexUpdate(this, name));
        for (Editor editor : editors) {
            Editor child = editor.childNodeAdded(name, after);
            if (child != null) {
                children.add(child);
            }
        }
        return CompositeEditor.compose(children);
    }

    @Override @NotNull
    public Editor childNodeChanged(
            String name, NodeState before, NodeState after)
            throws CommitFailedException {
        List<Editor> children = new ArrayList<>(1 + editors.size());
        children.add(new IndexUpdate(this, name));
        for (Editor editor : editors) {
            Editor child = editor.childNodeChanged(name, before, after);
            if (child != null) {
                children.add(child);
            }
        }
        return CompositeEditor.compose(children);
    }

    @Override @Nullable
    public Editor childNodeDeleted(String name, NodeState before)
            throws CommitFailedException {
        List<Editor> children = new ArrayList<>(editors.size());
        for (Editor editor : editors) {
            Editor child = editor.childNodeDeleted(name, before);
            if (child != null) {
                children.add(child);
            }
        }
        return CompositeEditor.compose(children);
    }

    public void commitProgress(IndexProgress indexProgress) {
        rootState.commitProgress(indexProgress);
    }

    protected Set<String> getReindexedDefinitions() {
        return rootState.progressReporter.getReindexedIndexPaths();
    }

    private void clearCorruptFlag(NodeBuilder definition, String indexPath) {
        PropertyState corrupt = definition.getProperty(IndexConstants.CORRUPT_PROPERTY_NAME);
        //Remove any corrupt property
        if (corrupt != null) {
            definition.removeProperty(IndexConstants.CORRUPT_PROPERTY_NAME);
            log.info("Removing corrupt flag from index [{}] which has been marked " +
                    "as corrupt since [{}]", indexPath, corrupt.getValue(Type.DATE));
        }
    }

    private static String getIndexPath(String path, String indexName) {
        if (PathUtils.denotesRoot(path)) {
            return "/" + INDEX_DEFINITIONS_NAME + "/" + indexName;
        }
        return path + "/" + INDEX_DEFINITIONS_NAME + "/" + indexName;
    }

    private Editor wrapProgress(Editor editor) {
        return rootState.progressReporter.wrapProgress(editor);
    }

    public static class MissingIndexProviderStrategy {

        /**
         * The value of this flag determines the behavior of
         * {@link #onMissingIndex(String, NodeBuilder, String)}. If
         * {@code false} (default value), the method will set the
         * {@code reindex} flag to true and log a warning. if {@code true}, the
         * method will throw a {@link CommitFailedException} failing the commit.
         */
        private boolean failOnMissingIndexProvider = Boolean
                .getBoolean("oak.indexUpdate.failOnMissingIndexProvider");

        private final Set<String> ignore = Set.of("disabled", "ordered");

        public void onMissingIndex(String type, NodeBuilder definition, String indexPath)
                throws CommitFailedException {
            if (isDisabled(type)) {
                return;
            }
            // trigger reindexing when an indexer becomes available
            PropertyState ps = definition.getProperty(REINDEX_PROPERTY_NAME);
            if (ps != null && ps.getValue(BOOLEAN)) {
                // already true, skip the update
                return;
            }

            if (failOnMissingIndexProvider) {
                throw new CommitFailedException("IndexUpdate", 1,
                        "Missing index provider detected for type [" + type
                                + "] on index [" + indexPath + "]");
            } else {
                log.warn(
                        "Missing index provider of type [{}], requesting reindex on [{}]",
                        type, indexPath);
                definition.setProperty(REINDEX_PROPERTY_NAME, true);
            }
        }

        boolean isDisabled(String type) {
            return ignore.contains(type);
        }

        void setFailOnMissingIndexProvider(boolean failOnMissingIndexProvider) {
            this.failOnMissingIndexProvider = failOnMissingIndexProvider;
        }
    }

    public IndexUpdate withMissingProviderStrategy(
            MissingIndexProviderStrategy missingProvider) {
        rootState.setMissingProvider(missingProvider);
        return this;
    }

    private static final class IndexUpdateRootState {
        final IndexEditorProvider provider;
        final String async;
        final NodeState root;
        final CommitInfo commitInfo;
        final IndexDisabler indexDisabler;
        private boolean ignoreReindexFlags = IGNORE_REINDEX_FLAGS;
        final Set<IndexCommitCallback> indexCommitCallbacks = SetUtils.newIdentityHashSet();
        final CorruptIndexHandler corruptIndexHandler;
        final IndexingProgressReporter progressReporter;
        private int changedNodeCount;
        private int changedPropertyCount;
        private MissingIndexProviderStrategy missingProvider = new MissingIndexProviderStrategy();
        private IndexDefinitionAudit indexDefinitionAudit;
        private CommitHook indexAuthPreflight;
        final Set<String> diffIndexApplied = new HashSet<>();

        private IndexUpdateRootState(IndexEditorProvider provider, String async, NodeState root,
                                     NodeBuilder builder, IndexUpdateCallback updateCallback,
                                     NodeTraversalCallback traversalCallback,
                                     CommitInfo commitInfo, CorruptIndexHandler corruptIndexHandler) {
            this.provider = requireNonNull(provider);
            this.async = async;
            this.root = requireNonNull(root);
            this.commitInfo = commitInfo;
            this.corruptIndexHandler = corruptIndexHandler;
            this.indexDisabler = new IndexDisabler(builder);
            this.progressReporter = new IndexingProgressReporter(updateCallback, traversalCallback);
            if (!isAsync() && commitInfo != null) {
                Object cc = commitInfo.getInfo().get(CommitContext.NAME);
                if (cc instanceof CommitContext commitContext) {
                    Object preflight = commitContext.get(ContentRepositoryImpl.INDEX_AUTH_PREFLIGHT);
                    if (preflight instanceof CommitHook commitHook) {
                        this.indexAuthPreflight = commitHook;
                    }
                }
            }
        }

        public IndexUpdateCallback newCallback(String indexPath, boolean reindex, long estimatedCount) {
            progressReporter.registerIndex(indexPath, reindex, estimatedCount);
            return new ReportingCallback(indexPath, reindex);
        }

        public boolean isAsync() {
            return async != null;
        }

        public void nodeRead(PathSource pathSource) throws CommitFailedException {
            changedNodeCount++;
            progressReporter.traversedNode(pathSource);
        }

        public void propertyChanged(String name) {
            changedPropertyCount++;
        }

        public String getIndexingStats() {
            return String.format("changedNodeCount %d, changedPropertyCount %d",
                    changedNodeCount, changedPropertyCount);
        }

        public void setMissingProvider(MissingIndexProviderStrategy missingProvider) {
            this.missingProvider = missingProvider;
        }

        void setIgnoreReindexFlags(boolean ignoreReindexFlags) {
            this.ignoreReindexFlags = ignoreReindexFlags;
        }

        void registerIndexCommitCallbackInternal(IndexCommitCallback callback) {
            indexCommitCallbacks.add(callback);
        }

        public void commitProgress(IndexProgress indexProgress) {
            for (IndexCommitCallback icc : indexCommitCallbacks) {
                try {
                    icc.commitProgress(indexProgress);
                } catch (Exception e) {
                    log.warn("Commit progress callback threw an exception. Saving ourselves.", e);
                }
            }
        }

        private class ReportingCallback implements ContextAwareCallback, IndexingContext {
            final String indexPath;
            final boolean reindex;

            public ReportingCallback(String indexPath, boolean reindex) {
                this.indexPath = indexPath;
                this.reindex = reindex;
            }

            @Override
            public void indexUpdate() throws CommitFailedException {
                progressReporter.indexUpdate(indexPath);
            }

            //~------------------------------< ContextAwareCallback >

            @Override
            public IndexingContext getIndexingContext() {
                return this;
            }

            //~--------------------------------< IndexingContext >

            @Override
            public String getIndexPath() {
                return indexPath;
            }

            @Override
            public CommitInfo getCommitInfo() {
                return commitInfo;
            }

            @Override
            public boolean isReindexing() {
                return reindex;
            }

            @Override
            public boolean isAsync() {
                return IndexUpdateRootState.this.isAsync();
            }

            @Override
            public void indexUpdateFailed(Exception e) {
                corruptIndexHandler.indexUpdateFailed(async, indexPath, e);
            }

            @Override
            public void registerIndexCommitCallback(IndexCommitCallback callback) {
                registerIndexCommitCallbackInternal(callback);
            }
        }
    }

}
