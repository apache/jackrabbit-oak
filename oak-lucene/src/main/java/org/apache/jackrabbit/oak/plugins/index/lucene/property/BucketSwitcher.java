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

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.apache.jackrabbit.oak.api.PropertyState;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.collections.IterableUtils;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_ASYNC_INDEXED_TO;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_AT;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_HEAD_BUCKET;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_PREVIOUS_BUCKET;

/**
 * Takes care of switching the buckets used by non unique property indexes
 * based on the associated async indexer state and tracker visibility.
 *
 * It also ensures that unnecessary changes are not done if the property index
 * does not get updated.
 */
class BucketSwitcher {
    private static final Logger log = LoggerFactory.getLogger(BucketSwitcher.class);
    private static final int MAX_TRACKER_HOLD_MULTIPLIER = 10;
    private static final long DEFAULT_MAX_TRACKER_HOLD_MILLIS = TimeUnit.MINUTES.toMillis(5);

    private final NodeBuilder builder;
    private final long now;
    private final long retentionMillis;
    private final boolean checkpointCoversPrevious;
    @Nullable
    private final Long trackerIndexedTo;
    private boolean metadataUpdated;
    private boolean retentionPending;

    public BucketSwitcher(NodeBuilder builder) {
        this(builder, 0, -1, true, null);
    }

    /**
     * @param now                      current time in millis on the cleaner's clock
     * @param retentionMillis          minimum time (cleaner clock) a previous bucket is kept after
     *                                 async checkpoint coverage is verified so cluster write propagation
     *                                 and remote index trackers catch up; negative disables retention
     * @param checkpointCoversPrevious true if the lane's completed async checkpoint was created at or
     *                                 after the switch commit (shows head moved past previous)
     * @param trackerIndexedTo         lastIndexedTo seen by the local IndexTracker (or -1 if not yet
     *                                 opened / failing persisted reopen), or null when no tracker is attached
     */
    public BucketSwitcher(NodeBuilder builder, long now, long retentionMillis,
                          boolean checkpointCoversPrevious, @Nullable Long trackerIndexedTo) {
        this.builder = builder;
        this.now = now;
        this.retentionMillis = retentionMillis;
        this.checkpointCoversPrevious = checkpointCoversPrevious;
        this.trackerIndexedTo = trackerIndexedTo;
    }

    public boolean switchBucket(long lastIndexedTo) {
        String head = builder.getString(PROP_HEAD_BUCKET);

        if (head == null) {
            //Cleaner ran before any updates to index
            //nothing to do further
            return false;
        }

        NodeBuilder headb = builder.getChildNode(head);
        long headLastIndexedTo = getOptionalValue(headb, PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH, 0);

        if (headLastIndexedTo > lastIndexedTo) {
            //> Should not happen in general as it means that
            //async indexer clock switched back for some reason
            return false;
        }

        String previous = builder.getString(PROP_PREVIOUS_BUCKET);
        if (previous != null) {
            if (!canReleasePrevious(previous, lastIndexedTo)) {
                //Queries may still depend on the previous bucket, keep collecting in head
                return metadataUpdated;
            }
            if (retentionMillis >= 0 && (headLastIndexedTo == lastIndexedTo
                    || asyncIndexedToTimeSameAsPrevious(previous, lastIndexedTo))) {
                //Previous bucket is now covered and past retention even though async indexer
                //has not moved again (e.g. repository went idle); release previous for cleanup
                builder.removeProperty(PROP_PREVIOUS_BUCKET);
                return true;
            }
        }

        if (headLastIndexedTo == lastIndexedTo) {
            //Async indexer has yet not moved so keep current state
            return false;
        }

        if (previous != null && asyncIndexedToTimeSameAsPrevious(previous, lastIndexedTo)) {
            //Async indexer has yet not moved so keep current state
            return false;
        }

        if (headb.getChildNodeCount(1) > 0) {
            //Bucket non empty case
            //Create new head bucket and switch previous to current head
            String nextHeadName = String.valueOf(Integer.parseInt(head) + 1);
            builder.child(nextHeadName);
            builder.setProperty(PROP_HEAD_BUCKET, nextHeadName);
            builder.setProperty(PROP_PREVIOUS_BUCKET, head);
            headb.setProperty(PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH, lastIndexedTo);
        } else {
            //Bucket remains empty
            //Avoid unnecessary new bucket creation or any other changes
            if (headLastIndexedTo == 0) {
                //Only update time if not already set
                headb.setProperty(PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH, lastIndexedTo);
            }
            //Remove any previous bucket reference
            builder.removeProperty(PROP_PREVIOUS_BUCKET);
        }

        return builder.isModified() || metadataUpdated;
    }

    public boolean isRetentionPending() {
        return retentionPending;
    }

    public Iterable<String> getOldBuckets() {
        String head = builder.getString(PROP_HEAD_BUCKET);
        String previous = builder.getString(PROP_PREVIOUS_BUCKET);
        return IterableUtils.filter(builder.getChildNodeNames(),
                name -> !Objects.equals(name, head) && !Objects.equals(name, previous)
        );
    }

    private boolean canReleasePrevious(String previous, long lastIndexedTo) {
        if (retentionMillis < 0) {
            return true;
        }

        NodeBuilder previousb = builder.getChildNode(previous);
        long coveredAt = getOptionalValue(previousb, PROP_COVERED_AT, -1L);
        long coveredAsyncIndexedTo = getOptionalValue(previousb, PROP_COVERED_ASYNC_INDEXED_TO, -1L);

        if (coveredAsyncIndexedTo > lastIndexedTo) {
            coveredAt = -1L;
            coveredAsyncIndexedTo = -1L;
            previousb.removeProperty(PROP_COVERED_AT);
            previousb.removeProperty(PROP_COVERED_ASYNC_INDEXED_TO);
            metadataUpdated = true;
        }

        if (coveredAt < 0) {
            if (asyncIndexedToTimeSameAsPrevious(previous, lastIndexedTo) || !checkpointCoversPrevious) {
                return false;
            }
            if (retentionMillis == 0 && (trackerIndexedTo == null || trackerIndexedTo >= lastIndexedTo)) {
                return true;
            }
            coveredAt = now;
            coveredAsyncIndexedTo = lastIndexedTo;
            previousb.setProperty(PROP_COVERED_AT, coveredAt);
            previousb.setProperty(PROP_COVERED_ASYNC_INDEXED_TO, coveredAsyncIndexedTo);
            metadataUpdated = true;
        }

        if (now < coveredAt) {
            log.warn("Cleaner clock moved backward while retaining previous bucket [{}]; "
                    + "resetting coveredAt from {} to {}", previous, coveredAt, now);
            coveredAt = now;
            previousb.setProperty(PROP_COVERED_AT, coveredAt);
            metadataUpdated = true;
        }

        long elapsed = now - coveredAt;
        if (elapsed < retentionMillis) {
            retentionPending = true;
            return false;
        }

        if (trackerIndexedTo != null && trackerIndexedTo < coveredAsyncIndexedTo) {
            long maxTrackerHoldMillis = maxTrackerHoldMillis(retentionMillis);
            if (elapsed < maxTrackerHoldMillis) {
                retentionPending = true;
                return false;
            }
            log.warn("Releasing previous bucket [{}] after {} ms despite local IndexTracker at {} (< {}); "
                    + "persisted index reopen may be failing",
                    previous, elapsed, trackerIndexedTo, coveredAsyncIndexedTo);
        }

        return true;
    }

    private static long maxTrackerHoldMillis(long retentionMillis) {
        if (retentionMillis <= 0) {
            return DEFAULT_MAX_TRACKER_HOLD_MILLIS;
        }
        if (retentionMillis > Long.MAX_VALUE / MAX_TRACKER_HOLD_MULTIPLIER) {
            return Long.MAX_VALUE;
        }
        return Math.max(DEFAULT_MAX_TRACKER_HOLD_MILLIS, retentionMillis * MAX_TRACKER_HOLD_MULTIPLIER);
    }

    private boolean asyncIndexedToTimeSameAsPrevious(String previous, long lastIndexedTo) {
        long previousAsyncIndexedTo = getOptionalValue(builder.getChildNode(previous),
                PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH, 0L);
        return previousAsyncIndexedTo == lastIndexedTo;
    }

    private static long getOptionalValue(NodeBuilder nb, String propName, long defaultVal) {
        PropertyState ps = nb.getProperty(propName);
        return ps == null ? defaultVal : ps.getValue(Type.LONG);
    }
}
