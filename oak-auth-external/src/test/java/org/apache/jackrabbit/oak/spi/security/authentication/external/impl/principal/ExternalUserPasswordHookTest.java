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
package org.apache.jackrabbit.oak.spi.security.authentication.external.impl.principal;

import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.junit.Test;

import static org.apache.jackrabbit.JcrConstants.JCR_PRIMARYTYPE;
import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.EMPTY_NODE;
import static org.apache.jackrabbit.oak.plugins.memory.ModifiedNodeState.squeeze;
import static org.apache.jackrabbit.oak.spi.security.authentication.external.impl.ExternalIdentityConstants.REP_EXTERNAL_ID;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.NT_REP_PASSWORD;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.NT_REP_USER;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_AUTHORIZABLE_ID;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PASSWORD;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PASSWORD_LAST_MODIFIED;
import static org.apache.jackrabbit.oak.spi.security.user.UserConstants.REP_PWD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ExternalUserPasswordHookTest {

    private final ExternalUserPasswordHook hook = new ExternalUserPasswordHook("/");

    private static NodeBuilder user(NodeBuilder parent, String name, boolean external, boolean password, boolean pwdNode) {
        NodeBuilder user = parent.child(name)
                .setProperty(JCR_PRIMARYTYPE, NT_REP_USER, Type.NAME)
                .setProperty(REP_AUTHORIZABLE_ID, name);
        if (external) {
            user.setProperty(REP_EXTERNAL_ID, name + ";idp");
        }
        if (password) {
            user.setProperty(REP_PASSWORD, "hash");
        }
        if (pwdNode) {
            user.child(REP_PWD)
                    .setProperty(JCR_PRIMARYTYPE, NT_REP_PASSWORD, Type.NAME)
                    .setProperty(REP_PASSWORD_LAST_MODIFIED, 1L);
        }
        return user;
    }

    private NodeState process(NodeState before, NodeState after) {
        return hook.processCommit(before, after, CommitInfo.EMPTY);
    }

    @Test
    public void testOnlyUserRootProcessed() {
        NodeBuilder builder = EMPTY_NODE.builder();
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        user(builder.child("custom").child("users").child("folder"), "inside", true, true, true);
        user(builder.child("custom").child("other"), "sibling", true, true, false);
        user(builder.child("content"), "outside", true, true, false);

        NodeState after = new ExternalUserPasswordHook("/custom/users").processCommit(before, builder.getNodeState(), CommitInfo.EMPTY);
        NodeState inside = after.getChildNode("custom").getChildNode("users").getChildNode("folder").getChildNode("inside");
        assertFalse(inside.hasProperty(REP_PASSWORD));
        assertFalse(inside.hasChildNode(REP_PWD));
        assertTrue(after.getChildNode("custom").getChildNode("other").getChildNode("sibling").hasProperty(REP_PASSWORD));
        assertTrue(after.getChildNode("content").getChildNode("outside").hasProperty(REP_PASSWORD));
    }

    @Test
    public void testRemovesPasswordFromModifiedExternalUser() {
        NodeBuilder builder = EMPTY_NODE.builder();
        user(builder.child("users"), "external", true, true, true);
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        builder.child("users").child("external").setProperty("description", "updated");

        NodeState user = process(before, builder.getNodeState()).getChildNode("users").getChildNode("external");
        assertFalse(user.hasProperty(REP_PASSWORD));
        assertFalse(user.hasChildNode(REP_PWD));
        assertTrue(user.hasProperty(REP_EXTERNAL_ID));
        assertEquals("updated", user.getString("description"));
    }

    @Test
    public void testRemovesPasswordNodeWithoutPassword() {
        NodeBuilder builder = EMPTY_NODE.builder();
        user(builder, "external", true, false, true);
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        builder.child("external").setProperty("description", "updated");

        assertFalse(process(before, builder.getNodeState()).getChildNode("external").hasChildNode(REP_PWD));
    }

    @Test
    public void testRemovesPasswordFromAddedExternalUser() {
        NodeBuilder builder = EMPTY_NODE.builder();
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        user(builder.child("users").child("folder"), "external", true, true, false);

        NodeState user = process(before, builder.getNodeState()).getChildNode("users").getChildNode("folder").getChildNode("external");
        assertTrue(user.exists());
        assertFalse(user.hasProperty(REP_PASSWORD));
    }

    @Test
    public void testExternalUserWithoutPasswordUnchanged() {
        NodeBuilder builder = EMPTY_NODE.builder();
        user(builder, "external", true, false, false);
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        builder.child("external").setProperty("description", "updated");
        NodeState after = builder.getNodeState();

        assertEquals(after, process(before, after));
    }

    @Test
    public void testLocalUserPasswordUnchanged() {
        NodeBuilder builder = EMPTY_NODE.builder();
        user(builder, "local", false, true, true);
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        builder.child("local").setProperty(REP_PASSWORD, "changed");
        NodeState after = builder.getNodeState();

        assertEquals(after, process(before, after));
    }

    @Test
    public void testUnmodifiedExternalUserUnchanged() {
        NodeBuilder builder = EMPTY_NODE.builder();
        user(builder, "external", true, true, true);
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        builder.setProperty("description", "updated");
        NodeState after = builder.getNodeState();

        assertEquals(after, process(before, after));
    }

    @Test
    public void testHiddenNodesIgnored() {
        NodeBuilder builder = EMPTY_NODE.builder();
        NodeState before = squeeze(builder.getNodeState());
        builder = before.builder();
        user(builder.child(":hidden"), "external", true, true, false);
        NodeState after = builder.getNodeState();

        assertEquals(after, process(before, after));
    }
}
