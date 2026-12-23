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

import java.security.Principal;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import javax.security.auth.Subject;

import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.apache.jackrabbit.oak.spi.whiteboard.DefaultWhiteboard;
import org.apache.jackrabbit.oak.spi.whiteboard.WhiteboardUtils;
import org.apache.jackrabbit.oak.commons.PathUtils;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.spi.commit.CommitContext;
import org.apache.jackrabbit.oak.spi.commit.CommitHook;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.DefaultValidator;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.commit.MoveTracker;
import org.apache.jackrabbit.oak.spi.commit.Validator;
import org.apache.jackrabbit.oak.spi.commit.ValidatorProvider;
import org.apache.jackrabbit.oak.spi.security.OpenSecurityProvider;
import org.apache.jackrabbit.oak.spi.security.SecurityProvider;
import org.apache.jackrabbit.oak.spi.security.authentication.AuthInfoImpl;
import org.apache.jackrabbit.oak.spi.security.authorization.AuthorizationConfiguration;
import org.apache.jackrabbit.oak.spi.security.authorization.OpenAuthorizationConfiguration;
import org.apache.jackrabbit.oak.spi.security.authorization.permission.PermissionProvider;
import org.apache.jackrabbit.oak.spi.security.authorization.permission.TreePermission;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeState;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.jetbrains.annotations.NotNull;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.apache.jackrabbit.oak.plugins.memory.EmptyNodeState.EMPTY_NODE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MutableRootTest {

    private final NodeStore store = new MemoryNodeStore();
    private final TestPermissionProvider permissionProvider = spy(new TestPermissionProvider());

    private MutableRoot root;
    private SecurityProvider securityProvider;
    private ContentSessionImpl session;

    @Before
    public void before() {
        SecurityProvider sp = new OpenSecurityProvider() {
            @NotNull
            @Override
            public <T> T getConfiguration(@NotNull Class<T> configClass) {
                if (AuthorizationConfiguration.class == configClass) {
                    return (T) new OpenAuthorizationConfiguration() {
                        @NotNull
                        @Override
                        public PermissionProvider getPermissionProvider(@NotNull Root root, @NotNull String workspaceName, @NotNull Set<Principal> principals) {
                            return permissionProvider;
                        }
                    };
                } else {
                    return super.getConfiguration(configClass);
                }
            }
        };
        ContentSessionImpl cs = Mockito.mock(ContentSessionImpl.class);
        when(cs.toString()).thenReturn("contentSession");
        when(cs.getAuthInfo()).thenReturn(AuthInfoImpl.EMPTY);
        when(cs.getWorkspaceName()).thenReturn("default");
        securityProvider = sp;
        session = cs;
        root = new MutableRoot(store, new EmptyHook(), "default", new Subject(), sp, null, null, cs);
    }

    /**
     * @see <a href"https://issues.apache.org/jira/browse/OAK-5355">OAK-5355</a>
     */
    @Test
    public void testCommit() throws Exception {
        MutableTree t = root.getTree(PathUtils.ROOT_PATH);
        NodeBuilder nb = t.getNodeBuilder();
        assertTrue(nb instanceof SecureNodeBuilder);

        assertEquals(canReadRootTree(t), nb.exists());

        // commit resets the permissionprovider, which in our test scenario alters
        // the 'denyAll' flag.
        root.commit();

        assertEquals(canReadRootTree(t), nb.exists());

        MutableTree t2 = root.getTree(PathUtils.ROOT_PATH);
        NodeBuilder nb2 = t.getNodeBuilder();

        assertEquals(canReadRootTree(t2), nb.exists());
        assertEquals(nb2.exists(), nb.exists());
    }

    @Test
    public void testPermissionAware() throws CommitFailedException {
        PermissionProvider pp = root.getPermissionProvider();
        assertNotNull(pp);
        assertSame(permissionProvider, pp);
        assertSame(permissionProvider, root.getPermissionProvider());
        root.refresh();
        assertSame(permissionProvider, root.getPermissionProvider());
        root.rebase();
        assertSame(permissionProvider, root.getPermissionProvider());
        root.commit();
        assertSame(permissionProvider, root.getPermissionProvider());
        verify(permissionProvider, times(3)).refresh();
    }

    @Test
    public void testPermissionAwareNoValue() throws CommitFailedException {
        root.refresh();
        root.rebase();
        root.commit();
        verify(permissionProvider, never()).refresh();
    }

    @Test
    public void testIndexAuthPreflightNotVisibleToObservers() throws Exception {
        final Object[] seenByHook = {null};
        final Object[] seenByObserver = {"unset"};
        CommitHook capture = (b, a, info) -> {
            Object cc = info.getInfo().get(CommitContext.NAME);
            seenByHook[0] = ((CommitContext) cc).get(ContentRepositoryImpl.INDEX_AUTH_PREFLIGHT);
            return a;
        };
        ((MemoryNodeStore) store).addObserver((s, info) -> {
            if (info != null && !info.isExternal()) {
                Object cc = info.getInfo().get(CommitContext.NAME);
                if (cc != null) {
                    seenByObserver[0] = ((CommitContext) cc).get(ContentRepositoryImpl.INDEX_AUTH_PREFLIGHT);
                }
            }
        });
        MutableRoot r = new MutableRoot(store, capture, "default", new Subject(), securityProvider, null, null, session);
        r.getTree(PathUtils.ROOT_PATH).addChild("x");
        r.commit();
        assertNotNull("hook must see the pre-flight", seenByHook[0]);
        assertEquals("observer must not see the pre-flight", null, seenByObserver[0]);
    }

    @Test
    public void testIndexAuthPreflightDeduplication() throws Exception {
        final AtomicInteger runs = new AtomicInteger();
        final boolean[] failNext = {false};
        ValidatorProvider counting = new ValidatorProvider() {
            @Override
            protected Validator getRootValidator(NodeState before, NodeState after, CommitInfo info) {
                runs.incrementAndGet();
                return new DefaultValidator() {
                    @Override
                    public void enter(NodeState before, NodeState after) throws CommitFailedException {
                        if (failNext[0]) {
                            failNext[0] = false;
                            throw new CommitFailedException(CommitFailedException.ACCESS, 0, "denied");
                        }
                    }
                };
            }
        };
        SecurityProvider sp = new OpenSecurityProvider() {
            @NotNull
            @Override
            public <T> T getConfiguration(@NotNull Class<T> configClass) {
                if (AuthorizationConfiguration.class == configClass) {
                    return (T) new OpenAuthorizationConfiguration() {
                        @NotNull
                        @Override
                        public List<? extends ValidatorProvider> getValidators(@NotNull String workspaceName,
                                @NotNull Set<Principal> principals, @NotNull MoveTracker moveTracker) {
                            return Collections.singletonList(counting);
                        }
                    };
                }
                return super.getConfiguration(configClass);
            }
        };
        final CommitHook[] preflight = {null};
        CommitHook capture = (b, a, info) -> {
            Object cc = info.getInfo().get(CommitContext.NAME);
            preflight[0] = (CommitHook) ((CommitContext) cc).get(ContentRepositoryImpl.INDEX_AUTH_PREFLIGHT);
            return a;
        };
        MutableRoot r = new MutableRoot(store, capture, "default", new Subject(), sp, null, null, session);
        r.getTree(PathUtils.ROOT_PATH).addChild("x");
        r.commit();
        assertNotNull(preflight[0]);
        int base = runs.get();

        NodeState b = EMPTY_NODE;
        NodeBuilder ab = EMPTY_NODE.builder();
        ab.child("a");
        NodeState a = ab.getNodeState();
        preflight[0].processCommit(b, a, CommitInfo.EMPTY);
        assertEquals(base + 1, runs.get());
        // identical (b, a): skipped
        preflight[0].processCommit(b, a, CommitInfo.EMPTY);
        assertEquals(base + 1, runs.get());
        // new (b, a2): revalidated
        NodeBuilder ab2 = EMPTY_NODE.builder();
        ab2.child("a2");
        NodeState a2 = ab2.getNodeState();
        failNext[0] = true;
        try {
            preflight[0].processCommit(b, a2, CommitInfo.EMPTY);
            fail("expected CommitFailedException");
        } catch (CommitFailedException expected) {
            // failure must not be cached
        }
        assertEquals(base + 2, runs.get());
        // retry after failure: revalidated and passes
        preflight[0].processCommit(b, a2, CommitInfo.EMPTY);
        assertEquals(base + 3, runs.get());
        preflight[0].processCommit(b, a2, CommitInfo.EMPTY);
        assertEquals(base + 3, runs.get());
    }

    private boolean canReadRootTree(@NotNull Tree t) {
        return permissionProvider.getTreePermission(t, TreePermission.EMPTY).canRead();
    }

    private boolean preflightRegistered(String prop, Boolean toggleState) throws Exception {
        String old = System.getProperty(ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION);
        try {
            if (prop == null) {
                System.clearProperty(ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION);
            } else {
                System.setProperty(ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION, prop);
            }
            final Object[] seen = {null};
            CommitHook capture = (b, a, info) -> {
                Object cc = info.getInfo().get(CommitContext.NAME);
                seen[0] = ((CommitContext) cc).get(ContentRepositoryImpl.INDEX_AUTH_PREFLIGHT);
                return a;
            };
            DefaultWhiteboard wb = new DefaultWhiteboard();
            ContentRepositoryImpl repo = new ContentRepositoryImpl(store, capture, "default", null, null,
                    new OpenSecurityProvider(), null, wb);
            try {
                if (toggleState != null) {
                    List<FeatureToggle> toggles = WhiteboardUtils.getServices(wb, FeatureToggle.class);
                    assertEquals(1, toggles.size());
                    assertEquals(ContentRepositoryImpl.FT_OAK_12606, toggles.get(0).getName());
                    assertEquals(!Boolean.parseBoolean(prop), toggles.get(0).isEnabled());
                    toggles.get(0).setEnabled(toggleState);
                }
                try (ContentSession cs = repo.login(null, null)) {
                    Root r = cs.getLatestRoot();
                    r.getTree(PathUtils.ROOT_PATH).addChild("tgl" + System.nanoTime());
                    r.commit();
                }
            } finally {
                repo.close();
            }
            assertTrue(WhiteboardUtils.getServices(wb, FeatureToggle.class).isEmpty());
            return seen[0] != null;
        } finally {
            if (old == null) {
                System.clearProperty(ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION);
            } else {
                System.setProperty(ContentRepositoryImpl.PROP_DISABLE_EARLY_INDEX_AUTHORIZATION_VALIDATION, old);
            }
        }
    }

    @Test
    public void testEarlyIndexAuthorizationSystemPropertyAndToggle() throws Exception {
        assertTrue(preflightRegistered(null, null));
        assertFalse(preflightRegistered(null, Boolean.FALSE));
        assertFalse(preflightRegistered("true", null));
        assertTrue(preflightRegistered("true", Boolean.TRUE));
        // only "true" disables the early authorization
        for (String prop : new String[] {"false", "", "yes"}) {
            assertTrue(prop, preflightRegistered(prop, null));
        }
    }
}
