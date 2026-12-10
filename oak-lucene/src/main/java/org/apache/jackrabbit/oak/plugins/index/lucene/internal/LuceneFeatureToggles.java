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
package org.apache.jackrabbit.oak.plugins.index.lucene.internal;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Holder for {@code oak-lucene} feature toggle flags. The {@code .internal} package is deliberately left
 * out of {@code Export-Package} (see oak-lucene/pom.xml), so the public fields here are bundle-internal
 * and can be removed once a toggle is retired without an OSGi baseline / API compatibility break -- unlike a
 * toggle declared directly on a class in an exported package.
 */
public final class LuceneFeatureToggles {

    private LuceneFeatureToggles() {
    }

    /**
     * Feature toggle for OAK-12173: update the index tracker synchronously at activation so indexes
     * built before this service started can be used right away.
     * Enabled by default (bug fix). When set to {@code false}, waits for the observer to update the tracker.
     */
    public static final String FT_OAK_12173 = "FT_OAK-12173";
    public static final AtomicBoolean FT_OAK_12173_ENABLE = new AtomicBoolean(true);

    /**
     * Feature toggle for OAK-12469: unregister services in reverse order in
     * {@code LuceneIndexProviderService.deactivate()}.
     * Enabled by default (bug fix). When set to {@code false}, restores the legacy registration order.
     */
    public static final String FT_OAK_12469 = "FT_OAK-12469";
    public static final AtomicBoolean FT_OAK_12469_ENABLE = new AtomicBoolean(true);

    /**
     * Feature toggle for OAK-12574: keep switched out buckets of synchronous property indexes
     * until the async indexer covered them and index trackers had time to pick that up.
     * Enabled by default (bug fix). When set to {@code false}, buckets are purged on the next switch.
     */
    public static final String FT_OAK_12574 = "FT_OAK-12574";
    public static final AtomicBoolean FT_OAK_12574_ENABLE = new AtomicBoolean(true);
}
