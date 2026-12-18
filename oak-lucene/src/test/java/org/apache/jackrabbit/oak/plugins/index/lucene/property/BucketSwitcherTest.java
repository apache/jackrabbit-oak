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

import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.collections.ListUtils;
import org.apache.jackrabbit.oak.spi.state.EqualsDiff;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.junit.Test;

import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_ASYNC_INDEXED_TO;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_COVERED_AT;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_HEAD_BUCKET;
import static org.apache.jackrabbit.oak.plugins.index.lucene.property.HybridPropertyIndexUtil.PROP_PREVIOUS_BUCKET;
import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.EMPTY_NODE;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class BucketSwitcherTest {
    private NodeBuilder builder = EMPTY_NODE.builder();
    private BucketSwitcher bs = new BucketSwitcher(builder);

    @Test
    public void basic() throws Exception {
        bs.switchBucket(100);
        assertThat(ListUtils.toList(bs.getOldBuckets()), empty());
    }

    @Test
    public void singleUnusedBucket() throws Exception {
        builder.child("1");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        bs.switchBucket(100);
        assertThat(ListUtils.toList(bs.getOldBuckets()), empty());
    }

    @Test
    public void twoBucket_HeadUnused() throws Exception {
        builder.child("1");
        builder.child("2");
        builder.setProperty(PROP_HEAD_BUCKET, "2");
        builder.setProperty(PROP_PREVIOUS_BUCKET, "1");

        bs.switchBucket(100);
        assertFalse(builder.hasProperty(PROP_PREVIOUS_BUCKET));
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void twoBuckets_BothUsed() throws Exception {
        builder.child("2").child("foo");
        builder.child("1");
        builder.setProperty(PROP_HEAD_BUCKET, "2");
        builder.setProperty(PROP_PREVIOUS_BUCKET, "1");

        bs.switchBucket(100);

        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertTrue(builder.hasChildNode("3"));

        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void twoBuckets_2Switches() throws Exception{
        builder.child("2").child("foo");
        builder.child("1");
        builder.setProperty(PROP_HEAD_BUCKET, "2");
        builder.setProperty(PROP_PREVIOUS_BUCKET, "1");

        bs.switchBucket(100);

        bs.switchBucket(150);
        assertFalse(builder.hasProperty(PROP_PREVIOUS_BUCKET));
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1", "2"));
    }

    /**
     * Test the case where lastIndexedTo time does not change i.e. async indexer
     * has not moved on between different run. In such a case the property index
     * state should remain same and both head and previous bucket should not be
     * changed
     */
    @Test
    public void twoBuckets_NoChange() throws Exception{
        builder.child("2").child("foo");
        builder.child("1");
        builder.setProperty(PROP_HEAD_BUCKET, "2");
        builder.setProperty(PROP_PREVIOUS_BUCKET, "1");

        NodeState state0 = builder.getNodeState();
        assertTrue(bs.switchBucket(100));

        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));

        NodeState state1 = builder.getNodeState();
        assertFalse(bs.switchBucket(100));

        //No changed in async indexer state so current bucket state would remain
        //as previous
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));

        NodeState state2 = builder.getNodeState();
        assertFalse(bs.switchBucket(100));

        //Async indexer time still not changed. So head bucket remains same
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));

        NodeState state3 = builder.getNodeState();

        assertTrue(EqualsDiff.equals(state1, state2));
        assertTrue(EqualsDiff.equals(state2, state3));
    }

    /**
     * Test the case where async indexer state changes i.e. lastIndexedTo changes
     * however nothing new got indexed in property index. In such a case
     * after the second run there should be no previous bucket
     */
    @Test
    public void twoBucket_IndexedToTimeChange() throws Exception{
        builder.child("2").child("foo");
        builder.child("1");
        builder.setProperty(PROP_HEAD_BUCKET, "2");
        builder.setProperty(PROP_PREVIOUS_BUCKET, "1");

        NodeState state0 = builder.getNodeState();
        assertTrue(bs.switchBucket(100));

        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1"));

        NodeState state1 = builder.getNodeState();
        assertTrue(bs.switchBucket(150));

        //This time previous bucket should be discarded
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1", "2"));

        NodeState state2 = builder.getNodeState();
        assertTrue(bs.switchBucket(200));

        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(bs.getOldBuckets()), containsInAnyOrder("1", "2"));

        //assert no change done after previous is removed
        //not even change of asyncIndexedTo
        NodeState state3 = builder.getNodeState();
        assertTrue(EqualsDiff.equals(state2, state3));
    }

    @Test
    public void checkpointNotCoveringPreviousRetainsBucket() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 100, true, 900L).switchBucket(900));
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        builder.child("2").child("bar");

        // Async lastIndexedTo advanced, but its checkpoint was taken before the switch
        BucketSwitcher uncovered = new BucketSwitcher(builder, 5000, 100, false, 5000L);
        assertFalse(uncovered.switchBucket(5000));
        assertFalse(uncovered.isRetentionPending());
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));
        assertFalse(builder.getChildNode("1").hasProperty(PROP_COVERED_AT));
    }

    @Test
    public void retentionLifecycle_NonEmptyHead() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 100, true, 900L).switchBucket(900));
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        builder.child("2").child("bar");

        // Checkpoint covers bucket 1 at lastIndexedTo=905 (even << R after switch): coveredAt recorded
        BucketSwitcher covered = new BucketSwitcher(builder, 1010, 100, true, 905L);
        assertTrue(covered.switchBucket(905));
        assertTrue(covered.isRetentionPending());
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));
        assertEquals(1010L, builder.getChildNode("1").getProperty(PROP_COVERED_AT).getValue(Type.LONG).longValue());
        assertEquals(905L, builder.getChildNode("1").getProperty(PROP_COVERED_ASYNC_INDEXED_TO).getValue(Type.LONG).longValue());

        // Still within retention window (now < coveredAt + R)
        BucketSwitcher waiting = new BucketSwitcher(builder, 1109, 100, true, 905L);
        assertFalse(waiting.switchBucket(950));
        assertTrue(waiting.isRetentionPending());
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        // Retention elapsed and async moved past 905: bucket 1 released and bucket 2 becomes previous
        BucketSwitcher release = new BucketSwitcher(builder, 1110, 100, true, 950L);
        assertTrue(release.switchBucket(950));
        assertFalse(release.isRetentionPending());
        assertEquals("3", builder.getString(PROP_HEAD_BUCKET));
        assertEquals("2", builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(release.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void retention_IdleRepoReleasesPreviousWithoutFurtherAsyncAdvance() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        // Switch bucket 1 -> previous at lastIndexedTo=900
        assertTrue(new BucketSwitcher(builder, 1000, 100, true, 900L).switchBucket(900));
        // Covered at lastIndexedTo=950 (head 2 is still empty)
        BucketSwitcher covered = new BucketSwitcher(builder, 1050, 100, true, 950L);
        assertTrue(covered.switchBucket(950));
        assertTrue(covered.isRetentionPending());
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        // New write arrives in head 2 while repo async stays at 950
        builder.child("2").child("bar");

        // At now=1150 (lastIndexedTo still 950, head 2 non-empty), bucket 1 is released if head can switch,
        // or if headLastIndexedTo == lastIndexedTo it clears previous while keeping head
        builder.getChildNode("2").setProperty(PROP_ASYNC_INDEXED_TO_TIME_AT_SWITCH, 950L);
        BucketSwitcher release = new BucketSwitcher(builder, 1150, 100, true, 950L);
        assertTrue(release.switchBucket(950));
        assertFalse(release.isRetentionPending());
        assertEquals("2", builder.getString(PROP_HEAD_BUCKET));
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(release.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void retention_LaggingTrackerRetainsPastRetentionWindow() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 100, true, 900L).switchBucket(900));
        // Checkpoint covers at lastIndexedTo=950, but local tracker is still at 900
        BucketSwitcher covered = new BucketSwitcher(builder, 1050, 100, true, 900L);
        assertTrue(covered.switchBucket(950));
        assertTrue(covered.isRetentionPending());

        // Even long after retentionMillis (now=5000), lagging tracker (900 < 950) keeps bucket 1 retained
        BucketSwitcher lagging = new BucketSwitcher(builder, 5000, 100, true, 900L);
        assertFalse(lagging.switchBucket(950));
        assertTrue(lagging.isRetentionPending());
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        // Once tracker catches up to >= 950, bucket 1 is released
        BucketSwitcher caughtUp = new BucketSwitcher(builder, 5010, 100, true, 950L);
        assertTrue(caughtUp.switchBucket(950));
        assertFalse(caughtUp.isRetentionPending());
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(caughtUp.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void retention_TrackerHoldCappedAtMaxHoldTime() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        long retentionMs = 60_000L;
        long maxHoldMs = retentionMs * 10; // 600_000L (>= 5m floor)
        assertTrue(new BucketSwitcher(builder, 1000, retentionMs, true, -1L).switchBucket(900));
        // Covered at now=1050, tracker stuck at -1 (bad persisted index)
        BucketSwitcher covered = new BucketSwitcher(builder, 1050, retentionMs, true, -1L);
        assertTrue(covered.switchBucket(950));
        assertTrue(covered.isRetentionPending());

        // Held just before coveredAt + 10*R
        BucketSwitcher stillHeld = new BucketSwitcher(builder, 1050 + maxHoldMs - 1, retentionMs, true, -1L);
        assertFalse(stillHeld.switchBucket(950));
        assertTrue(stillHeld.isRetentionPending());
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        // Released at coveredAt + 10*R so sync bucket cannot grow without bound
        BucketSwitcher cappedRelease = new BucketSwitcher(builder, 1050 + maxHoldMs, retentionMs, true, -1L);
        assertTrue(cappedRelease.switchBucket(950));
        assertFalse(cappedRelease.isRetentionPending());
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(cappedRelease.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void zeroRetentionWithCaughtUpTrackerReleasesImmediately() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 0, true, 900L).switchBucket(900));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        BucketSwitcher release = new BucketSwitcher(builder, 1005, 0, true, 950L);
        assertTrue(release.switchBucket(950));
        assertFalse(release.isRetentionPending());
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertFalse(builder.getChildNode("1").hasProperty(PROP_COVERED_AT));
        assertThat(ListUtils.toList(release.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void retention_ClockBackwardAfterCoveredResetsCoveredAt() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 100, true, null).switchBucket(900));
        assertTrue(new BucketSwitcher(builder, 1200, 100, true, null).switchBucket(950));
        assertEquals(1200L, builder.getChildNode("1").getProperty(PROP_COVERED_AT).getValue(Type.LONG).longValue());

        // Cleaner clock jumps backward to 500 (< coveredAt=1200): coveredAt resets to 500, previous retained
        BucketSwitcher backward = new BucketSwitcher(builder, 500, 100, true, null);
        assertTrue(backward.switchBucket(950));
        assertTrue(backward.isRetentionPending());
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));
        assertEquals(500L, builder.getChildNode("1").getProperty(PROP_COVERED_AT).getValue(Type.LONG).longValue());

        assertFalse(new BucketSwitcher(builder, 599, 100, true, null).switchBucket(950));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));

        BucketSwitcher release = new BucketSwitcher(builder, 600, 100, true, null);
        assertTrue(release.switchBucket(950));
        assertNull(builder.getString(PROP_PREVIOUS_BUCKET));
        assertThat(ListUtils.toList(release.getOldBuckets()), containsInAnyOrder("1"));
    }

    @Test
    public void retention_AsyncLaneResetReevaluatesCoverage() {
        builder.child("1").child("foo");
        builder.setProperty(PROP_HEAD_BUCKET, "1");

        assertTrue(new BucketSwitcher(builder, 1000, 100, true, null).switchBucket(900));
        assertTrue(new BucketSwitcher(builder, 1050, 100, true, null).switchBucket(950));
        assertTrue(builder.getChildNode("1").hasProperty(PROP_COVERED_AT));

        // Async lane reset to 920 (< coveredAsyncIndexedTo=950, > headLastIndexedTo=0) with uncovered checkpoint
        BucketSwitcher reset = new BucketSwitcher(builder, 1200, 100, false, null);
        assertTrue(reset.switchBucket(920));
        assertFalse(reset.isRetentionPending());
        assertFalse(builder.getChildNode("1").hasProperty(PROP_COVERED_AT));
        assertEquals("1", builder.getString(PROP_PREVIOUS_BUCKET));
    }
}
