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

import java.util.List;
import java.util.Set;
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

    static void registerMetrics(NodeStore store, StatisticsProvider statisticsProvider) {
        statisticsProvider.getGauge(TRAVERSED_NODES, () -> getTraversedNodes(store));
        statisticsProvider.getGauge(DURATION_MILLIS, () -> getDurationMillis(store));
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
