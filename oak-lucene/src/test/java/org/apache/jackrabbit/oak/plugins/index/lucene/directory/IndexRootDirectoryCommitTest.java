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
package org.apache.jackrabbit.oak.plugins.index.lucene.directory;

import java.io.Closeable;
import java.io.File;
import java.util.Arrays;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
import org.apache.jackrabbit.oak.commons.internal.concurrent.ExecutorUtils;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexCopier;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexTracker;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.reader.DefaultIndexReaderFactory;
import org.apache.jackrabbit.oak.plugins.memory.ArrayBasedBlob;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.security.internal.SecurityProviderBuilder;
import org.apache.jackrabbit.oak.spi.commit.CommitHook;
import org.apache.jackrabbit.oak.spi.commit.Observer;
import org.apache.jackrabbit.oak.spi.query.QueryIndexProvider;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.security.SecurityProvider;
import org.apache.jackrabbit.oak.spi.security.authorization.AuthorizationConfiguration;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEX_DEFINITIONS_NAME;
import static org.apache.jackrabbit.oak.spi.mount.Mounts.defaultMountInfoProvider;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies that a commit using an index with an invalid unique id is rejected.
 */
public class IndexRootDirectoryCommitTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder(new File("target"));

    @Test
    public void commitWithInvalidUidIsRejected() throws Exception {
        File outer = temporaryFolder.newFolder("outer");
        File indexRootDir = new File(outer, "repository/index");
        File sibling = new File(outer, "sibling");
        assertTrue(new File(indexRootDir, "content_testIdx-first").mkdirs());
        assertTrue(sibling.mkdirs());

        AtomicBoolean armed = new AtomicBoolean();
        AtomicReference<String> uid = new AtomicReference<>("first/../../../sibling/x");
        byte[] fileContent = {1, 2, 3, 4};
        CommitHook definitionWriter = (before, after, info) -> {
            if (!armed.get()) {
                return after;
            }
            NodeBuilder b = after.builder();
            NodeBuilder oakIndex = b.child("content").child(INDEX_DEFINITIONS_NAME);
            oakIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            NodeBuilder idx = oakIndex.child("testIdx");
            idx.setProperty(JcrConstants.JCR_PRIMARYTYPE, "oak:QueryIndexDefinition", Type.NAME);
            idx.setProperty("type", "lucene");
            idx.setProperty("reindex", false);
            idx.setProperty("compatVersion", 2L);
            idx.child(":status").setProperty("uid", uid.get());
            NodeBuilder data = idx.child(":data");
            data.child("file.bin").setProperty("jcr:data", new ArrayBasedBlob(fileContent), Type.BINARY);
            b.child("content").child("trigger").setProperty(JcrConstants.JCR_PRIMARYTYPE,
                    "nt:unstructured", Type.NAME);
            return b.getNodeState();
        };

        IndexCopier copier = new IndexCopier(ExecutorUtils.directExecutor(), indexRootDir, true);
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
        Oak oak = new Oak(new MemoryNodeStore());
        ContentRepository repo = oak
                .with(new InitialContent())
                .with(sp)
                .with(definitionWriter)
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
            }

            try (ContentSession s = repo.login(new SimpleCredentials("admin", "admin".toCharArray()), null)) {
                Root root = s.getLatestRoot();
                root.getTree("/content").setProperty("touch", "1");
                armed.set(true);
                try {
                    root.commit();
                    fail("commit must be rejected");
                } catch (CommitFailedException e) {
                    // IndexRootDirectory.getIndexDir rejects the uid
                    Throwable t = e;
                    boolean found = false;
                    while (t != null) {
                        found |= t.getMessage() != null && t.getMessage().contains("invalid unique id");
                        t = t.getCause();
                    }
                    assertTrue(String.valueOf(e), found);
                } finally {
                    armed.set(false);
                }
            }

            String[] left = sibling.list();
            assertNotNull(left);
            try (ContentSession s = repo.login(new SimpleCredentials("admin", "admin".toCharArray()), null)) {
                assertFalse("rejected commit must not persist",
                        s.getLatestRoot().getTree("/content/oak:index/testIdx").exists());
            }
            assertEquals("sibling dir must stay empty: " + Arrays.toString(left), 0, left.length);

            Path indexRoot = indexRootDir.toPath().toRealPath();
            Path siblingPath = sibling.toPath().toRealPath();
            List<Path> created;
            try (Stream<Path> s = Files.walk(outer.toPath())) {
                created = s.collect(Collectors.toList());
            }
            for (Path p : created) {
                Path real = p.toRealPath();
                boolean allowed = real.startsWith(indexRoot) || real.equals(siblingPath)
                        || real.equals(outer.toPath().toRealPath())
                        || real.equals(indexRoot.getParent());
                assertTrue("unexpected path outside index root: " + real, allowed);
            }

            // positive control: same fixture with a safe uid materializes the exact bytes inside the index root
            uid.set("safe1");
            try (ContentSession s = repo.login(new SimpleCredentials("admin", "admin".toCharArray()), null)) {
                Root root = s.getLatestRoot();
                root.getTree("/content").setProperty("touch", "2");
                armed.set(true);
                try {
                    root.commit();
                } finally {
                    armed.set(false);
                }
            }
            List<Path> files;
            try (Stream<Path> s = Files.walk(outer.toPath())) {
                files = s.filter(p -> p.getFileName().toString().equals("file.bin"))
                        .collect(Collectors.toList());
            }
            assertEquals("file.bin must be materialized exactly once: " + files, 1, files.size());
            assertTrue("file must stay inside index root: " + files.get(0),
                    files.get(0).toRealPath().startsWith(indexRoot));
            assertArrayEquals(fileContent, Files.readAllBytes(files.get(0)));
            assertEquals(0, sibling.list().length);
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
}
