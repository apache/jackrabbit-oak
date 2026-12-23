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

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.jackrabbit.oak.plugins.index.progress.IndexingProgressReporter;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.spi.toggle.Feature;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class ReindexProgress implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ReindexProgress.class);

    static final String TRAVERSED_NODES = "REINDEX_TRAVERSED_NODES";
    static final String DURATION_MILLIS = "REINDEX_DURATION_MILLIS";

    private static final Set<ReindexProgress> RUNNING = ConcurrentHashMap.newKeySet();

    private static final Map<StatisticsProvider, List<WeakReference<NodeStore>>> METRIC_STORES = new WeakHashMap<>();

    private final NodeStore store;
    private final IndexingProgressReporter reporter;
    private final long initialCount;
    private final long startNanos = System.nanoTime();
    private long finalCount = -1;
    private long finalElapsedMillis = -1;

    private ReindexProgress(NodeStore store, IndexingProgressReporter reporter) {
        this.store = store;
        this.reporter = reporter;
        this.initialCount = reporter.getTraversalCount();
        RUNNING.add(this);
    }

    static synchronized ReindexProgress start(NodeStore store, IndexingProgressReporter reporter, Feature feature) {
        if (store == null || feature == null || !feature.isEnabled()) {
            return null;
        }
        // Providers keep the first supplier; capture only the shared weak store list.
        METRIC_STORES.forEach((statisticsProvider, stores) -> {
            if (stores.stream().anyMatch(reference -> reference.get() == store)) {
                try {
                    statisticsProvider.getGauge(TRAVERSED_NODES,
                            () -> getRunning(stores).stream().mapToLong(ReindexProgress::getTraversedNodes).sum());
                    statisticsProvider.getGauge(DURATION_MILLIS,
                            () -> getRunning(stores).stream().mapToLong(ReindexProgress::getElapsedMillis).max().orElse(0));
                } catch (RuntimeException e) {
                    LOG.warn("Unable to register reindex progress gauges; continuing reindexing", e);
                }
            }
        });
        return new ReindexProgress(store, reporter);
    }

    static synchronized void configureMetrics(NodeStore store, StatisticsProvider statisticsProvider) {
        List<WeakReference<NodeStore>> stores = METRIC_STORES.computeIfAbsent(
                statisticsProvider, key -> new ArrayList<>());
        stores.removeIf(reference -> reference.get() == null);
        if (stores.stream().noneMatch(reference -> reference.get() == store)) {
            stores.add(new WeakReference<>(store));
        }
    }

    private static synchronized List<ReindexProgress> getRunning(List<WeakReference<NodeStore>> stores) {
        stores.removeIf(reference -> reference.get() == null);
        return RUNNING.stream()
                .filter(progress -> stores.stream().anyMatch(reference -> reference.get() == progress.store))
                .toList();
    }

    static List<ReindexProgress> getRunning(NodeStore store) {
        return RUNNING.stream().filter(progress -> progress.store == store).toList();
    }

    static long getTraversedNodes(NodeStore store) {
        return getRunning(store).stream().mapToLong(ReindexProgress::getTraversedNodes).sum();
    }

    static long getDurationMillis(NodeStore store) {
        return getRunning(store).stream().mapToLong(ReindexProgress::getElapsedMillis).max().orElse(0);
    }

    synchronized long getTraversedNodes() {
        return finalCount >= 0 ? finalCount : reporter.getTraversalCount() - initialCount;
    }

    synchronized long getElapsedMillis() {
        return finalElapsedMillis >= 0 ? finalElapsedMillis
                : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @Override
    public synchronized void close() {
        finalCount = getTraversedNodes();
        finalElapsedMillis = getElapsedMillis();
        RUNNING.remove(this);
    }
}
