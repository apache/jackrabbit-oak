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
package org.apache.jackrabbit.oak.plugins.index.lucene;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;

import javax.jcr.GuestCredentials;
import javax.jcr.SimpleCredentials;

import org.apache.jackrabbit.JcrConstants;
import org.apache.jackrabbit.oak.InitialContent;
import org.apache.jackrabbit.oak.Oak;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.ContentRepository;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.security.authorization.composite.CompositeAuthorizationConfiguration;
import org.apache.jackrabbit.oak.security.authorization.AuthorizationConfigurationImpl;
import org.apache.jackrabbit.oak.plugins.nodetype.TypeEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.property.PropertyIndexEditorProvider;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.namepath.impl.GlobalNameMapper;
import org.apache.jackrabbit.oak.commons.internal.concurrent.ExecutorUtils;
import org.apache.jackrabbit.oak.plugins.index.lucene.reader.DefaultIndexReaderFactory;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.security.internal.SecurityProviderBuilder;
import org.apache.jackrabbit.oak.spi.commit.Observer;
import org.apache.jackrabbit.oak.spi.query.QueryIndexProvider;
import org.apache.jackrabbit.oak.spi.security.SecurityProvider;
import org.apache.jackrabbit.oak.spi.security.authorization.AuthorizationConfiguration;
import org.apache.jackrabbit.oak.namepath.NamePathMapper;
import org.apache.jackrabbit.api.security.JackrabbitAccessControlList;
import org.apache.jackrabbit.oak.spi.security.principal.EveryonePrincipal;
import javax.jcr.security.AccessControlManager;
import javax.jcr.security.Privilege;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEX_DEFINITIONS_NAME;
import static org.apache.jackrabbit.oak.spi.mount.Mounts.defaultMountInfoProvider;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies that hidden index nodes cannot be staged through namespace mappings or moves.
 */
public class HiddenIndexNodesTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder(new File("target"));

    @Test
    public void hiddenIndexNodesCannotBeStaged() throws Exception {
        MemoryNodeStore store = new MemoryNodeStore();
        IndexCopier copier = new IndexCopier(ExecutorUtils.directExecutor(), temporaryFolder.newFolder("index"));
        IndexTracker tracker = new IndexTracker(
                new DefaultIndexReaderFactory(defaultMountInfoProvider(), copier));
        LuceneIndexProvider provider = new LuceneIndexProvider(tracker);
        LuceneIndexEditorProvider editorProvider =
                new LuceneIndexEditorProvider(copier, tracker, null, null, defaultMountInfoProvider());
        SecurityProvider sp = SecurityProviderBuilder.newBuilder().build();
        ((AuthorizationConfigurationImpl)
                ((CompositeAuthorizationConfiguration)
                        sp.getConfiguration(AuthorizationConfiguration.class)).getDefaultConfig())
                .bindMountInfoProvider(defaultMountInfoProvider());
        ContentRepository repo = new Oak(store)
                .with(new InitialContent())
                .with(sp)
                .with((QueryIndexProvider) provider)
                .with((Observer) provider)
                .with(editorProvider)
                .with(new PropertyIndexEditorProvider())
                .with(new TypeEditorProvider())
                .createContentRepository();
        try {
            try (ContentSession s = repo.login(new SimpleCredentials("admin", "admin".toCharArray()), null)) {
                Root r = s.getLatestRoot();
                Tree content = r.getTree("/").addChild("content");
                content.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                r.commit();
                AccessControlManager acm = sp.getConfiguration(AuthorizationConfiguration.class)
                        .getAccessControlManager(r, NamePathMapper.DEFAULT);
                JackrabbitAccessControlList acl = (JackrabbitAccessControlList)
                        acm.getApplicablePolicies("/").nextAccessControlPolicy();
                acl.addAccessControlEntry(EveryonePrincipal.getInstance(),
                        new Privilege[]{acm.privilegeFromName("jcr:read")});
                acm.setPolicy("/", acl);
                r.commit();
            }

            try (ContentSession s = repo.login(new GuestCredentials(), null)) {
                Root root = s.getLatestRoot();

                Tree nsData = root.getTree("/jcr:system/rep:namespaces").addChild("rep:nsdata");
                nsData.setProperty("urn%3Atest", "");
                assertNull(new GlobalNameMapper(root).getOakNameOrNull("{urn:test}status"));

                Tree oakIndex = root.getTree("/content").addChild(INDEX_DEFINITIONS_NAME);
                oakIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                Tree idx = oakIndex.addChild("testIdx");
                idx.setProperty(JcrConstants.JCR_PRIMARYTYPE, "oak:QueryIndexDefinition", Type.NAME);
                idx.setProperty("type", "lucene");
                idx.setProperty("reindex", false);
                Tree status = idx.addChild("status");
                status.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                status.setProperty("uid", "1");
                Tree data = idx.addChild("data");
                data.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                Tree file = data.addChild("file.bin");
                file.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                file.setProperty("jcr:data", new byte[]{1, 2, 3});

                assertFalse(root.move("/content/oak:index/testIdx/status", "/content/oak:index/testIdx/:status"));
                assertFalse(root.move("/content/oak:index/testIdx/data", "/content/oak:index/testIdx/:data"));

                assertAccessViolation(root);
            }
            assertFalse(store.getRoot().getChildNode("content").hasChildNode(INDEX_DEFINITIONS_NAME));
        } finally {
            closeAll(provider::close, copier::close, () -> {
                if (repo instanceof Closeable) {
                    ((Closeable) repo).close();
                }
            });
        }
    }

    private static void closeAll(Closeable... closeables) throws IOException {
        IOException failure = null;
        for (Closeable c : closeables) {
            try {
                c.close();
            } catch (IOException | RuntimeException e) {
                if (failure == null) {
                    failure = e instanceof IOException ? (IOException) e : new IOException(e);
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static void assertAccessViolation(Root root) {
        try {
            root.commit();
            fail("commit must be rejected");
        } catch (CommitFailedException e) {
            assertTrue("expected access violation but got " + e, e.isAccessViolation());
        }
    }
}
