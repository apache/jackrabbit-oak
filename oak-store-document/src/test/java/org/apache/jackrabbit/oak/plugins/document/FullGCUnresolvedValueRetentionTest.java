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
package org.apache.jackrabbit.oak.plugins.document;

import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.jackrabbit.oak.plugins.document.util.Utils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.apache.jackrabbit.oak.plugins.document.Collection.NODES;
import static org.apache.jackrabbit.oak.plugins.document.FullGCMode.ORPHANS_EMPTYPROPS_KEEP_ONE_ALL_PROPS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * OAK-12557: FullGC must keep the {@code _commitRoot} entries of a property,
 * which it skips because the visible value cannot be determined from the
 * local map of the document.
 */
public class FullGCUnresolvedValueRetentionTest extends UnresolvedLastRevTestBase {

    private static final String NODE = "/n";
    private static final String NODE_ID = Utils.getIdFromPath(NODE);
    private static final String LIVE = "live";
    private static final String OTHER = "other";

    /** Configuration value of {@link FullGCMode#ORPHANS_EMPTYPROPS_KEEP_ONE_ALL_PROPS}. */
    private static final int KEEP_ONE_ALL_PROPS_MODE = 6;

    private FullGCMode originalMode;

    private long asyncCounter;

    @Before
    public void saveMode() {
        originalMode = VersionGarbageCollector.getFullGcMode();
    }

    @After
    public void restoreMode() throws Exception {
        FieldUtils.writeStaticField(VersionGarbageCollector.class, "fullGcMode", originalMode, true);
    }

    @Test
    public void keepCommitRootOfSkippedProperty() throws Exception {
        createNodeStores(null);
        commitOnNode(reader, null, null);
        commitOnNode(reader, LIVE, "value");
        Revision live = store.find(NODES, NODE_ID).getLocalMap(LIVE).firstKey();
        // newer committed changes of the same cluster node, then split them
        // off to a previous document. The live value remains local
        for (int i = 0; i < 10; i++) {
            commitOnNode(reader, OTHER, "v" + i);
        }
        NodeDocument doc = store.find(NODES, NODE_ID);
        for (UpdateOp op : SplitOperations.forDocument(doc, reader,
                reader.getHeadRevision(), s -> 0L, 5)) {
            store.createOrUpdate(NODES, op);
        }
        // obsolete revisions, which FullGC will collect
        commitOnNode(reader, OTHER, "v10");
        commitOnNode(reader, OTHER, "v11");
        syncAll();

        // a newer value from the other cluster node, which the cluster node
        // running FullGC cannot resolve
        readerStore.freezeCommitRoot();
        RevisionVector beforeUnresolved = writer.getHeadRevision();
        commitOnNode(writer, LIVE, "newer");
        RevisionVector afterUnresolved = writer.getHeadRevision();
        doc = store.find(NODES, NODE_ID);
        Revision unresolved = doc.getLocalMap(LIVE).firstKey();

        // preconditions
        assertTrue(doc.getLocalCommitRoot().containsKey(live));
        assertTrue(doc.getLocalCommitRoot().containsKey(unresolved));
        assertTrue(doc.getPreviousRanges().firstKey().compareRevisionTimeThenClusterId(live) > 0);
        NodeDocument readerDoc = readerStore.find(NODES, NODE_ID);
        DocumentNodeState state = readerDoc.getNodeAtRevision(reader, reader.getHeadRevision(), null);
        assertEquals("value", state.getString(LIVE));
        assertNull(readerDoc.localCommitRevisionOfProperty(reader, state.getLastRevision(), LIVE));

        clock.waitUntil(clock.getTime() + TimeUnit.HOURS.toMillis(2));
        reader.getNodeCache().invalidateAll();
        reader.getNodeChildrenCache().invalidateAll();
        VersionGarbageCollector gc = new VersionGarbageCollector(reader,
                new VersionGCSupport(readerStore), true, false, false, KEEP_ONE_ALL_PROPS_MODE,
                0, 1000, 10000, TimeUnit.HOURS.toMillis(1), 0);
        assertEquals(ORPHANS_EMPTYPROPS_KEEP_ONE_ALL_PROPS, VersionGarbageCollector.getFullGcMode());
        gc.setFullGCPaths(Set.of(NODE), Set.of());
        // keep the previous document: revision GC must not collect it before FullGC runs
        gc.gc(3, TimeUnit.HOURS);

        doc = store.find(NODES, NODE_ID);
        assertEquals("obsolete revisions must be collected", 1, doc.getLocalMap(OTHER).size());
        assertEquals("values of the skipped property must be kept", 2, doc.getLocalMap(LIVE).size());
        assertTrue("_commitRoot of the visible value must be kept",
                doc.getLocalCommitRoot().containsKey(live));
        assertTrue("_commitRoot of the unresolved value must be kept",
                doc.getLocalCommitRoot().containsKey(unresolved));

        // read with a cluster node that does not have any commit values cached
        DocumentNodeStore other = builderProvider.newBuilder().clock(clock)
                .setClusterId(3).setAsyncDelay(0)
                .setLeaseCheckMode(LeaseCheckMode.DISABLED)
                .setCommitValueCacheSize(0)
                .setDocumentStore(store).getNodeStore();
        doc = store.find(NODES, NODE_ID);
        assertEquals("value", doc.getNodeAtRevision(other, beforeUnresolved, null).getString(LIVE));
        assertEquals("newer", doc.getNodeAtRevision(other, afterUnresolved, null).getString(LIVE));
    }

    /**
     * Commits a change on {@link #NODE} together with a change on
     * {@code /:async}, which makes the root document the commit root.
     */
    private void commitOnNode(DocumentNodeStore ns, String name, String value) throws Exception {
        long n = ++asyncCounter;
        commit(ns, b -> {
            if (name == null) {
                child(b, NODE);
            } else {
                child(b, NODE).setProperty(name, value);
            }
            b.child(":async").setProperty("n", n);
        });
    }
}
