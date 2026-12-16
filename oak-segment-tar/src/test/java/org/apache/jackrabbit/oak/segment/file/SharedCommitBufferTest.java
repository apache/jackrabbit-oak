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

package org.apache.jackrabbit.oak.segment.file;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.jackrabbit.oak.segment.file.FileStoreBuilder.fileStoreBuilder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;

import org.apache.jackrabbit.oak.segment.SegmentNodeStore;
import org.apache.jackrabbit.oak.segment.SegmentNodeStoreBuilders;
import org.apache.jackrabbit.oak.segment.spi.monitor.IOMonitorAdapter;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SharedCommitBufferTest {

    @TempDir
    Path directory;

    private static SegmentNodeStore nodeStore(FileStore store, boolean shareCommitBuffer) {
        String property = "oak.segmentNodeStore.shareCommitBuffer";
        String previous = System.setProperty(property, Boolean.toString(shareCommitBuffer));
        try {
            return SegmentNodeStoreBuilders.builder(store).build();
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void commitBufferSharingAcrossThreadsRespectsOptOut(boolean shareCommitBuffer) throws Exception {
        try (FileStore store = fileStoreBuilder(directory.toFile()).build()) {
            SegmentNodeStore nodes = nodeStore(store, shareCommitBuffer);
            var first = nodes.getRoot().builder();
            first.setChildNode("first");
            nodes.merge(first, EmptyHook.INSTANCE, CommitInfo.EMPTY);
            var segment = store.getRevisions().getHead().getSegmentId();

            ExecutorService other = Executors.newSingleThreadExecutor();
            try {
                other.submit(() -> {
                    var second = nodes.getRoot().builder();
                    second.setChildNode("second");
                    return nodes.merge(second, EmptyHook.INSTANCE, CommitInfo.EMPTY);
                }).get(10, SECONDS);
                var nextSegment = store.getRevisions().getHead().getSegmentId();
                if (shareCommitBuffer) {
                    assertEquals(segment, nextSegment);
                } else {
                    assertNotEquals(segment, nextSegment);
                }
                store.flush();
                assertTrue(nodes.getRoot().hasChildNode("first"));
                assertTrue(nodes.getRoot().hasChildNode("second"));
            } finally {
                other.shutdownNow();
            }
        }
    }

    @Test
    void commitWaitsForPreviousCommitBufferToBeAppended() throws Exception {
        var appending = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        try (FileStore store = fileStoreBuilder(directory.toFile()).withIOMonitor(new IOMonitorAdapter() {
            @Override
            public void beforeSegmentWrite(File file, long msb, long lsb, int length) {
                if (Thread.currentThread().getName().equals("paused-append")) {
                    appending.countDown();
                    try {
                        assertTrue(resume.await(10, SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
            }
        }).build()) {
            SegmentNodeStore nodes = nodeStore(store, true);
            var first = nodes.getRoot().builder();
            first.setChildNode("first");
            nodes.merge(first, EmptyHook.INSTANCE, CommitInfo.EMPTY);
            var second = nodes.getRoot().builder();
            second.setChildNode("second");
            var executor = Executors.newSingleThreadExecutor(task -> new Thread(task, "paused-append"));
            var other = Executors.newSingleThreadExecutor();
            try {
                var flush = executor.submit(() -> {
                    store.flush();
                    return null;
                });
                assertTrue(appending.await(10, SECONDS));
                var commit = other.submit(() -> nodes.merge(second, EmptyHook.INSTANCE, CommitInfo.EMPTY));
                assertThrows(TimeoutException.class, () -> commit.get(100, MILLISECONDS));
                resume.countDown();
                flush.get(10, SECONDS);
                assertTrue(commit.get(10, SECONDS).hasChildNode("first"));
                store.flush();
            } finally {
                resume.countDown();
                executor.shutdownNow();
                other.shutdownNow();
            }
        }
    }
}
