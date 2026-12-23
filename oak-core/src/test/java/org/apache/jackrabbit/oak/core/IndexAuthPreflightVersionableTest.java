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
package org.apache.jackrabbit.oak.core;

import java.util.concurrent.atomic.AtomicInteger;

import javax.jcr.SimpleCredentials;
import javax.jcr.security.AccessControlManager;

import org.apache.jackrabbit.JcrConstants;
import org.apache.jackrabbit.api.security.JackrabbitAccessControlList;
import org.apache.jackrabbit.api.security.user.User;
import org.apache.jackrabbit.commons.jackrabbit.authorization.AccessControlUtils;
import org.apache.jackrabbit.oak.AbstractSecurityTest;
import org.apache.jackrabbit.oak.Oak;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.plugins.index.IndexConstants;
import org.apache.jackrabbit.oak.plugins.index.IndexEditorProvider;
import org.apache.jackrabbit.oak.plugins.tree.TreeUtil;
import org.apache.jackrabbit.oak.spi.nodetype.NodeTypeConstants;
import org.apache.jackrabbit.oak.spi.security.privilege.PrivilegeConstants;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Early index authorization of commits that contain both versionable nodes and {@code oak:index} changes.
 */
public class IndexAuthPreflightVersionableTest extends AbstractSecurityTest {

    private static final String INDEX_TYPE = "recording";
    private static final String CONTENT = "/content";

    private final AtomicInteger indexEditorRequests = new AtomicInteger();

    @Override
    protected Oak withEditors(Oak oak) {
        return oak.with((IndexEditorProvider) (type, definition, root, callback) -> {
            if (INDEX_TYPE.equals(type)) {
                indexEditorRequests.incrementAndGet();
            }
            return null;
        });
    }

    @Test
    public void authorizedCommitWithoutPreflight() throws Exception {
        String prop = ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION;
        String old = System.getProperty(prop);
        System.setProperty(prop, "true");
        try {
            setupContent(PrivilegeConstants.REP_WRITE, PrivilegeConstants.JCR_VERSION_MANAGEMENT,
                    PrivilegeConstants.REP_INDEX_DEFINITION_MANAGEMENT);
            commitVersionableAndIndex();
            assertCommitted();
        } finally {
            if (old == null) {
                System.clearProperty(prop);
            } else {
                System.setProperty(prop, old);
            }
        }
    }

    @Test
    public void authorizedCommitWithPreflight() throws Exception {
        setupContent(PrivilegeConstants.REP_WRITE, PrivilegeConstants.JCR_VERSION_MANAGEMENT,
                PrivilegeConstants.REP_INDEX_DEFINITION_MANAGEMENT);
        commitVersionableAndIndex();
        assertCommitted();
    }

    @Test
    public void deniedIndexChangeIsRejectedBeforeIndexEditor() throws Exception {
        setupContent(PrivilegeConstants.REP_WRITE, PrivilegeConstants.JCR_VERSION_MANAGEMENT);
        assertRejectedBeforeIndexEditor();
    }

    @Test
    public void deniedVersionableChangeIsRejectedBeforeIndexEditor() throws Exception {
        setupContent(PrivilegeConstants.REP_WRITE, PrivilegeConstants.REP_INDEX_DEFINITION_MANAGEMENT);
        assertRejectedBeforeIndexEditor();
    }

    private void assertRejectedBeforeIndexEditor() throws Exception {
        try {
            commitVersionableAndIndex();
            fail("commit must be rejected");
        } catch (CommitFailedException e) {
            assertTrue(e.toString(), e.isAccessViolation());
        }
        assertEquals(0, indexEditorRequests.get());
        root.refresh();
        assertFalse(root.getTree(CONTENT + "/page").exists());
    }

    private void assertCommitted() {
        root.refresh();
        assertTrue(root.getTree(CONTENT + "/page").hasProperty(JcrConstants.JCR_VERSIONHISTORY));
        assertTrue(root.getTree(CONTENT + "/oak:index/idx").exists());
        assertTrue(indexEditorRequests.get() > 0);
    }

    private void setupContent(String... privileges) throws Exception {
        TreeUtil.addChild(root.getTree("/"), "content", NodeTypeConstants.NT_OAK_UNSTRUCTURED);
        User user = getTestUser();
        AccessControlManager acMgr = getAccessControlManager(root);
        JackrabbitAccessControlList acl = AccessControlUtils.getAccessControlList(acMgr, CONTENT);
        acl.addAccessControlEntry(user.getPrincipal(), privilegesFromNames(PrivilegeConstants.JCR_READ));
        acl.addAccessControlEntry(user.getPrincipal(), privilegesFromNames(privileges));
        acMgr.setPolicy(CONTENT, acl);
        root.commit();
    }

    private void commitVersionableAndIndex() throws Exception {
        String id = getTestUser().getID();
        try (ContentSession session = login(new SimpleCredentials(id, id.toCharArray()))) {
            Root r = session.getLatestRoot();
            Tree content = r.getTree(CONTENT);
            Tree page = TreeUtil.addChild(content, "page", NodeTypeConstants.NT_OAK_UNSTRUCTURED);
            TreeUtil.addMixin(page, JcrConstants.MIX_VERSIONABLE, root.getTree(NodeTypeConstants.NODE_TYPES_PATH), id);
            Tree index = TreeUtil.addChild(content, IndexConstants.INDEX_DEFINITIONS_NAME,
                    NodeTypeConstants.NT_OAK_UNSTRUCTURED);
            Tree definition = TreeUtil.addChild(index, "idx", IndexConstants.INDEX_DEFINITIONS_NODE_TYPE);
            definition.setProperty(IndexConstants.TYPE_PROPERTY_NAME, INDEX_TYPE);
            definition.setProperty(IndexConstants.REINDEX_PROPERTY_NAME, true, Type.BOOLEAN);
            r.commit();
        }
    }
}
