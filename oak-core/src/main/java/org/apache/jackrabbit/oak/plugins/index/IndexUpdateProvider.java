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

import org.apache.jackrabbit.oak.plugins.index.IndexUpdate.MissingIndexProviderStrategy;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.Editor;
import org.apache.jackrabbit.oak.spi.commit.EditorProvider;
import org.apache.jackrabbit.oak.spi.commit.VisibleEditor;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.spi.toggle.Feature;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class IndexUpdateProvider implements EditorProvider {

    /**
     * Feature toggle to record index definition changes in the repository.
     * Alternatively, the system property {@link IndexDefinitionAudit#ENABLED_PROPERTY} enables
     * it for all index updates in the JVM.
     */
    public static final String FT_OAK_12458 = "FT_OAK-12458";

    /**
     * Kill switch for live reindex monitoring: enabling the toggle disables monitoring.
     */
    public static final String FT_OAK_12568 = "FT_OAK-12568";

    private static final IndexUpdateCallback NOOP_CALLBACK = () -> {};

    private final IndexEditorProvider provider;

    private final String async;

    private final MissingIndexProviderStrategy missingStrategy;

    private CorruptIndexHandler corruptIndexHandler = CorruptIndexHandler.NOOP;

    private boolean ignoreReindexFlags = IndexUpdate.IGNORE_REINDEX_FLAGS;

    private Feature indexDefinitionAuditFeature;

    private boolean indexDefinitionAuditEnabled = Boolean.getBoolean(IndexDefinitionAudit.ENABLED_PROPERTY);

    private NodeStore reindexProgressStore;

    private Feature reindexProgressFeature;

    public IndexUpdateProvider(IndexEditorProvider provider, boolean failOnMissingIndexProvider) {
        this(provider, null, failOnMissingIndexProvider);
    }

    public IndexUpdateProvider(IndexEditorProvider provider) {
        this(provider, null, false);
    }

    public IndexUpdateProvider(
            @NotNull IndexEditorProvider provider, @Nullable String async, boolean failOnMissingIndexProvider) {
        this.provider = provider;
        this.async = async;
        this.missingStrategy = new MissingIndexProviderStrategy();
        this.missingStrategy.setFailOnMissingIndexProvider(failOnMissingIndexProvider);
    }

    @Override @Nullable
    public Editor getRootEditor(
            NodeState before, NodeState after,
            NodeBuilder builder, CommitInfo info) {

        IndexUpdate editor = new IndexUpdate(provider, async, after, builder, NOOP_CALLBACK, NodeTraversalCallback.NOOP, info, corruptIndexHandler)
                .withMissingProviderStrategy(missingStrategy);
        editor.setIgnoreReindexFlags(ignoreReindexFlags);
        editor.setIndexDefinitionAuditEnabled(isIndexDefinitionAuditEnabled());
        editor.setReindexProgress(reindexProgressStore, reindexProgressFeature);
        return VisibleEditor.wrap(editor);
    }

    /**
     * Associates live reindex progress with this repository for the IndexManager MBean.
     * Monitoring is disabled only when the supplied kill switch {@link #FT_OAK_12568} is enabled.
     */
    public void setReindexProgress(@Nullable NodeStore store, @Nullable Feature feature) {
        this.reindexProgressStore = store;
        this.reindexProgressFeature = feature;
    }

    /**
     * Configures live reindex monitoring and exports its two numeric gauges through the statistics provider.
     * Gauge registration is skipped if the supplied kill switch is enabled during setup.
     */
    public void setReindexProgress(NodeStore store, @Nullable Feature feature, StatisticsProvider statisticsProvider) {
        setReindexProgress(store, feature);
        ReindexProgress.registerMetrics(store, statisticsProvider, feature);
    }

    public void setCorruptIndexHandler(CorruptIndexHandler corruptIndexHandler) {
        this.corruptIndexHandler = corruptIndexHandler;
    }

    public void setIgnoreReindexFlags(boolean ignoreReindexFlags) {
        this.ignoreReindexFlags = ignoreReindexFlags;
    }

    /**
     * Whether index definition changes are recorded (system property, set explicitly, or feature toggle).
     */
    boolean isIndexDefinitionAuditEnabled() {
        return indexDefinitionAuditEnabled || (indexDefinitionAuditFeature != null && indexDefinitionAuditFeature.isEnabled());
    }

    public void setIndexDefinitionAuditFeature(@Nullable Feature indexDefinitionAuditFeature) {
        this.indexDefinitionAuditFeature = indexDefinitionAuditFeature;
    }

    /**
     * Enables or disables recording of index definition changes, independent of the feature
     * toggle (by default, it is enabled with the system property
     * {@link IndexDefinitionAudit#ENABLED_PROPERTY}).
     */
    public void setIndexDefinitionAuditEnabled(boolean enabled) {
        this.indexDefinitionAuditEnabled = enabled;
    }
}
