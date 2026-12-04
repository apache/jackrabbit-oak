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

final class ReindexProgress implements AutoCloseable {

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

    static ReindexProgress start(NodeStore store, IndexingProgressReporter reporter, Feature disableMonitoring) {
        if (store == null || (disableMonitoring != null && disableMonitoring.isEnabled())) {
            return null;
        }
        return new ReindexProgress(store, reporter);
    }

    static void registerMetrics(NodeStore store, StatisticsProvider statisticsProvider, Feature disableMonitoring) {
        if (disableMonitoring == null || !disableMonitoring.isEnabled()) {
            registerMetrics(store, statisticsProvider);
        }
    }

    static synchronized void registerMetrics(NodeStore store, StatisticsProvider statisticsProvider) {
        // Providers keep the first gauge supplier, so it must see later registrations without retaining stores.
        List<WeakReference<NodeStore>> stores = METRIC_STORES.computeIfAbsent(
                statisticsProvider, key -> new ArrayList<>());
        stores.removeIf(reference -> reference.get() == null);
        if (stores.stream().noneMatch(reference -> reference.get() == store)) {
            stores.add(new WeakReference<>(store));
        }
        statisticsProvider.getGauge(TRAVERSED_NODES,
                () -> getRunning(stores).stream().mapToLong(ReindexProgress::getTraversedNodes).sum());
        statisticsProvider.getGauge(DURATION_MILLIS,
                () -> getRunning(stores).stream().mapToLong(ReindexProgress::getElapsedMillis).max().orElse(0));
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
