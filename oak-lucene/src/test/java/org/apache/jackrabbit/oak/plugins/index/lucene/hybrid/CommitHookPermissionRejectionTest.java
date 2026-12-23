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
package org.apache.jackrabbit.oak.plugins.index.lucene.hybrid;

import java.io.Closeable;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.jcr.GuestCredentials;
import javax.jcr.SimpleCredentials;

import org.apache.jackrabbit.JcrConstants;
import org.apache.jackrabbit.oak.InitialContent;
import org.apache.jackrabbit.oak.Oak;
import org.apache.jackrabbit.oak.api.CommitFailedException;
import org.apache.jackrabbit.oak.api.ContentRepository;
import org.apache.jackrabbit.oak.api.ContentSession;
import org.apache.jackrabbit.oak.api.QueryEngine;
import org.apache.jackrabbit.oak.api.Result;
import org.apache.jackrabbit.oak.api.ResultRow;
import org.apache.jackrabbit.oak.api.Root;
import org.apache.jackrabbit.oak.api.Tree;
import org.apache.jackrabbit.oak.security.authorization.composite.CompositeAuthorizationConfiguration;
import org.apache.jackrabbit.oak.security.authorization.AuthorizationConfigurationImpl;
import org.apache.jackrabbit.oak.plugins.index.counter.NodeCounterEditorProvider;
import org.apache.jackrabbit.oak.plugins.nodetype.TypeEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.property.PropertyIndexEditorProvider;
import org.apache.jackrabbit.oak.query.QueryEngineSettings;
import org.apache.jackrabbit.oak.api.Type;
import org.apache.jackrabbit.oak.commons.internal.concurrent.ExecutorUtils;
import org.apache.jackrabbit.oak.plugins.index.AsyncIndexUpdate;
import org.apache.jackrabbit.oak.plugins.index.lucene.directory.CopyOnReadDirectory;
import org.apache.jackrabbit.oak.plugins.index.lucene.directory.CopyOnWriteDirectory;
import org.apache.jackrabbit.oak.plugins.index.lucene.directory.OakDirectory;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexCopier;
import org.apache.jackrabbit.oak.plugins.index.lucene.IndexTracker;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexDefinition;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexEditorProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.LuceneIndexProvider;
import org.apache.jackrabbit.oak.plugins.index.lucene.TestUtil;
import org.apache.jackrabbit.oak.plugins.index.lucene.reader.DefaultIndexReaderFactory;
import org.apache.jackrabbit.oak.plugins.index.lucene.util.LuceneIndexDefinitionBuilder;
import org.apache.jackrabbit.oak.plugins.index.search.FulltextIndexConstants;
import org.apache.jackrabbit.oak.plugins.memory.MemoryNodeStore;
import org.apache.jackrabbit.oak.security.internal.SecurityProviderBuilder;
import org.apache.jackrabbit.oak.spi.commit.Observer;
import org.apache.jackrabbit.oak.spi.query.QueryIndexProvider;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.security.SecurityProvider;
import org.apache.jackrabbit.oak.spi.security.authorization.AuthorizationConfiguration;
import org.apache.jackrabbit.oak.namepath.NamePathMapper;
import org.apache.jackrabbit.api.security.JackrabbitAccessControlList;
import org.apache.jackrabbit.oak.spi.security.principal.EveryonePrincipal;
import javax.jcr.security.AccessControlManager;
import javax.jcr.security.AccessControlPolicyIterator;
import javax.jcr.security.Privilege;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.apache.jackrabbit.oak.spi.whiteboard.Whiteboard;
import org.apache.jackrabbit.oak.spi.whiteboard.WhiteboardUtils;
import org.apache.jackrabbit.oak.stats.Clock;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.apache.jackrabbit.oak.plugins.index.IndexConstants.INDEX_DEFINITIONS_NAME;
import static org.apache.jackrabbit.oak.spi.mount.Mounts.defaultMountInfoProvider;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Verifies what the Lucene commit hooks leave behind (local files, queued docs)
 * when the commit is subsequently rejected by the PermissionValidator.
 */
public class CommitHookPermissionRejectionTest {

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder(new File("target"));

    private final Clock clock = new Clock.Virtual();
    private final QueryEngineSettings qeSettings =
            new QueryEngineSettings();
    private File indexRootDir;
    private List<String> baseline;
    private IndexCopier copier;
    private LuceneIndexProvider luceneIndexProvider;
    private NRTIndexFactory nrtIndexFactory;
    private RecordingQueue queue;
    private Whiteboard wb;
    private ContentRepository repository;
    private SecurityProvider securityProvider;
    private MemoryNodeStore store;

    /** DocumentQueue that records everything handed to it. */
    private static class RecordingQueue extends DocumentQueue {
        final List<LuceneDoc> added = new ArrayList<>();
        final List<Map<String, Collection<LuceneDoc>>> sync = new ArrayList<>();

        RecordingQueue(int size, IndexTracker tracker) {
            super(size, tracker, ExecutorUtils.directExecutor());
        }

        @Override
        public synchronized boolean add(LuceneDoc doc) {
            added.add(doc);
            return super.add(doc);
        }

        @Override
        public synchronized boolean addIfNotFullWithoutWait(LuceneDoc doc) {
            added.add(doc);
            return super.addIfNotFullWithoutWait(doc);
        }

        @Override
        public synchronized void addAllSynchronously(Map<String, Collection<LuceneDoc>> docsPerIndex) {
            sync.add(docsPerIndex);
            super.addAllSynchronously(docsPerIndex);
        }
    }

    @Before
    public void setUp() throws Exception {
        indexRootDir = temporaryFolder.newFolder("indexRoot");
        copier = new IndexCopier(ExecutorUtils.directExecutor(), indexRootDir);
        // IndexCopier itself creates an empty indexWriterDir/ on construction
        baseline = listFiles(indexRootDir);
        nrtIndexFactory = new NRTIndexFactory(copier, clock, 1, StatisticsProvider.NOOP);
        IndexTracker tracker = new IndexTracker(
                new DefaultIndexReaderFactory(defaultMountInfoProvider(), copier), nrtIndexFactory);
        luceneIndexProvider = new LuceneIndexProvider(tracker);
        queue = new RecordingQueue(100, tracker);
        LuceneIndexEditorProvider editorProvider =
                new LuceneIndexEditorProvider(copier, tracker, null, null, defaultMountInfoProvider());
        editorProvider.setIndexingQueue(queue);

        securityProvider = SecurityProviderBuilder.newBuilder().build();
        ((AuthorizationConfigurationImpl)
                ((CompositeAuthorizationConfiguration)
                        securityProvider.getConfiguration(AuthorizationConfiguration.class)).getDefaultConfig())
                .bindMountInfoProvider(defaultMountInfoProvider());
        store = new MemoryNodeStore();
        Oak oak = new Oak(store)
                .with(new InitialContent())
                .with(securityProvider)
                .with((QueryIndexProvider) luceneIndexProvider)
                .with((Observer) luceneIndexProvider)
                .with(new LocalIndexObserver(queue, StatisticsProvider.NOOP))
                .with(qeSettings)
                .with(editorProvider)
                .with(new PropertyIndexEditorProvider())
                .with(new TypeEditorProvider())
                .with(new NodeCounterEditorProvider())
                .withAsyncIndexing("async", TimeUnit.DAYS.toSeconds(1));
        wb = oak.getWhiteboard();
        repository = oak.createContentRepository();
    }

    @After
    public void tearDown() throws IOException {
        closeAll(luceneIndexProvider::close, nrtIndexFactory::close, copier::close, () -> {
            if (repository instanceof Closeable) {
                ((Closeable) repository).close();
            }
        });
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

    private ContentSession admin() throws Exception {
        return repository.login(new SimpleCredentials("admin", "admin".toCharArray()), null);
    }

    private ContentSession anonymous() throws Exception {
        return repository.login(new GuestCredentials(), null);
    }

    private void createContent() throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Tree content = r.getTree("/").addChild("content");
            content.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            Tree n = content.addChild("testNode");
            n.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            n.setProperty("foo", "bar");
            r.commit();
            // anonymous (everyone) may read and ONLY read below /content
            AccessControlManager acm = securityProvider.getConfiguration(AuthorizationConfiguration.class)
                    .getAccessControlManager(r, NamePathMapper.DEFAULT);
            JackrabbitAccessControlList acl = (JackrabbitAccessControlList)
                    acm.getApplicablePolicies("/").nextAccessControlPolicy();
            acl.addAccessControlEntry(EveryonePrincipal.getInstance(),
                    new Privilege[]{acm.privilegeFromName("jcr:read")});
            acm.setPolicy("/", acl);
            r.commit();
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

    private void stageIndexDef(Root root, String name, boolean async) {
        Tree oakIndex = root.getTree("/content").addChild(INDEX_DEFINITIONS_NAME);
        oakIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
        Tree idx = oakIndex.addChild(name);
        idx.setProperty(JcrConstants.JCR_PRIMARYTYPE, "oak:QueryIndexDefinition", Type.NAME);
        idx.setProperty("type", "lucene");
        idx.setProperty("reindex", true);
        if (async) {
            idx.setProperty("async", "async");
        }
    }

    private boolean existsAsAdmin(String path) throws Exception {
        try (ContentSession s = admin()) {
            return s.getLatestRoot().getTree(path).exists();
        }
    }

    private List<String> listFiles(File dir) throws IOException {
        Path base = dir.toPath();
        try (Stream<Path> s = Files.walk(base)) {
            return s.filter(p -> !p.equals(base))
                    .map(p -> base.relativize(p) + (Files.isDirectory(p) ? "/" : ""))
                    .sorted().collect(Collectors.toList());
        }
    }

    @Test
    public void rejectedSyncLuceneIndexIsNotPersisted() throws Exception {
        createContent();
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageIndexDef(r, "syncIdx", false);
            assertAccessViolation(r);
        }
        assertFalse("rejected index def must not be persisted", existsAsAdmin("/content/oak:index/syncIdx"));
    }

    @Test
    public void rejectedSyncLuceneIndexLeavesNoLocalFiles() throws Exception {
        createContent();
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageIndexDef(r, "syncIdx", false);
            assertAccessViolation(r);
        }
        assertFalse("rejected index def must not be persisted", existsAsAdmin("/content/oak:index/syncIdx"));
        List<String> files = listFiles(indexRootDir);
        assertEquals("rejected sync index must create nothing beyond the IndexCopier baseline", baseline, files);
    }

    private void stageFileIndex(Root root, String parentPath, String name, File outside) {
        Tree parent = root.getTree(parentPath);
        Tree oakIndex = parent.hasChild(INDEX_DEFINITIONS_NAME)
                ? parent.getChild(INDEX_DEFINITIONS_NAME) : parent.addChild(INDEX_DEFINITIONS_NAME);
        if (!oakIndex.hasProperty(JcrConstants.JCR_PRIMARYTYPE)) {
            oakIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
        }
        Tree idx = oakIndex.addChild(name);
        idx.setProperty(JcrConstants.JCR_PRIMARYTYPE, "oak:QueryIndexDefinition", Type.NAME);
        idx.setProperty("type", "lucene");
        idx.setProperty("reindex", true);
        idx.setProperty(FulltextIndexConstants.PERSISTENCE_NAME, FulltextIndexConstants.PERSISTENCE_FILE);
        idx.setProperty(FulltextIndexConstants.PERSISTENCE_PATH, outside.getAbsolutePath());
    }

    @Test
    public void deniedCommitMustNotOpenFileIndex() throws Exception {
        createContent();
        File outside = new File(temporaryFolder.newFolder("outerDenied"), "fileIdx");
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageFileIndex(r, "/", "fileIdx", outside);
            assertAccessViolation(r);
        }
        assertFalse("denied commit must not create " + outside, outside.exists());
    }

    @Test
    public void deniedNestedCommitMustNotOpenFileIndex() throws Exception {
        createContent();
        File outside = new File(temporaryFolder.newFolder("outerNested"), "nestedFileIdx");
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageFileIndex(r, "/content", "nestedFileIdx", outside);
            assertAccessViolation(r);
        }
        assertFalse("denied commit must not create " + outside, outside.exists());
    }

    @Test
    public void authorizedCommitCanOpenFileIndex() throws Exception {
        File outside = new File(temporaryFolder.newFolder("outerOk"), "fileIdx");
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            stageFileIndex(r, "/", "fileIdx", outside);
            r.commit();
        }
        assertTrue("authorized commit must open file index at " + outside, outside.exists());
    }

    private void setAnonymousAcl(String path, boolean allow, String privilege) throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            AccessControlManager acm = securityProvider.getConfiguration(AuthorizationConfiguration.class)
                    .getAccessControlManager(r, NamePathMapper.DEFAULT);
            AccessControlPolicyIterator applicable = acm.getApplicablePolicies(path);
            JackrabbitAccessControlList acl = (JackrabbitAccessControlList)
                    (applicable.hasNext() ? applicable.nextAccessControlPolicy() : acm.getPolicies(path)[0]);
            acl.addEntry(EveryonePrincipal.getInstance(),
                    new Privilege[]{acm.privilegeFromName(privilege)}, allow);
            acm.setPolicy(path, acl);
            r.commit();
        }
    }

    @Test
    public void authorizedNestedSubtreeUserCanOpenFileIndex() throws Exception {
        createContent();
        setAnonymousAcl("/content", true, "jcr:write");
        setAnonymousAcl("/content", true, "rep:indexDefinitionManagement");
        File outside = new File(temporaryFolder.newFolder("outerSubtreeOk"), "nestedAllowed");
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageFileIndex(r, "/content", "nestedAllowed", outside);
            r.commit();
        }
        assertTrue("authorized subtree commit must open file index", outside.exists());
    }

    @Test
    public void deniedNestedSubtreeUserWithRootWriteMustNotOpenFileIndex() throws Exception {
        createContent();
        setAnonymousAcl("/", true, "jcr:write");
        setAnonymousAcl("/", true, "rep:indexDefinitionManagement");
        setAnonymousAcl("/content", false, "jcr:write");
        setAnonymousAcl("/content", false, "rep:indexDefinitionManagement");
        File outside = new File(temporaryFolder.newFolder("outerSubtreeDenied"), "nestedDenied");
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageFileIndex(r, "/content", "nestedDenied", outside);
            assertAccessViolation(r);
        }
        assertFalse("denied commit must not create " + outside, outside.exists());
    }

    private static void writeDiffJson(Tree diffIndex, String json, String lastModified) {
        Tree file = diffIndex.hasChild("diff.json") ? diffIndex.getChild("diff.json") : diffIndex.addChild("diff.json");
        file.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
        Tree content = file.hasChild(JcrConstants.JCR_CONTENT)
                ? file.getChild(JcrConstants.JCR_CONTENT) : file.addChild(JcrConstants.JCR_CONTENT);
        content.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
        content.setProperty(JcrConstants.JCR_LASTMODIFIED, lastModified, Type.DATE);
        content.setProperty(JcrConstants.JCR_DATA, json.getBytes(StandardCharsets.UTF_8));
    }

    private void createDiffIndex() throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Tree diffIndex = r.getTree("/oak:index").addChild("diff.index");
            diffIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            diffIndex.setProperty("type", "disabled");
            writeDiffJson(diffIndex, "{}", "2026-01-01T00:00:00.000Z");
            r.commit();
        }
    }

    private static String fileIndexDiff(File outside) {
        return "{\"acme.fileIdx\":{\"type\":\"lucene\",\"reindex\":true,\""
                + FulltextIndexConstants.PERSISTENCE_NAME + "\":\"" + FulltextIndexConstants.PERSISTENCE_FILE
                + "\",\"" + FulltextIndexConstants.PERSISTENCE_PATH + "\":\""
                + outside.getAbsolutePath().replace("\\", "\\\\") + "\"}}";
    }

    @Test
    public void deniedDiffIndexExpansionMustNotOpenFileIndex() throws Exception {
        createContent();
        createDiffIndex();
        setAnonymousAcl("/oak:index/diff.index", true, "jcr:modifyProperties");
        setAnonymousAcl("/oak:index/diff.index", true, "rep:indexDefinitionManagement");
        File outside = new File(temporaryFolder.newFolder("outerDiffDenied"), "fileIdx");
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            writeDiffJson(r.getTree("/oak:index/diff.index"), fileIndexDiff(outside), "2026-01-02T00:00:00.000Z");
            assertAccessViolation(r);
        }
        assertFalse("denied diff index expansion must not create " + outside, outside.exists());
    }

    @Test
    public void unprivilegedDirectDiffIndexWithBlobMustNotCreateFileIndex() throws Exception {
        createContent();
        File outside = new File(temporaryFolder.newFolder("outerDiffDirect"), "fileIdx");
        String json = "{\"acme.fileIdx\":{\"type\":\"lucene\",\"reindex\":true,\"blobProp\":\":blobId:"
                + Base64.getEncoder().encodeToString("evil".getBytes(StandardCharsets.UTF_8)) + "\",\""
                + FulltextIndexConstants.PERSISTENCE_NAME + "\":\"" + FulltextIndexConstants.PERSISTENCE_FILE
                + "\",\"" + FulltextIndexConstants.PERSISTENCE_PATH + "\":\""
                + outside.getAbsolutePath().replace("\\", "\\\\") + "\"}}";
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            Tree diffIndex = r.getTree("/oak:index").addChild("diff.index");
            diffIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            diffIndex.setProperty("type", "disabled");
            writeDiffJson(diffIndex, json, "2026-01-02T00:00:00.000Z");
            assertAccessViolation(r);
        }
        assertFalse("unauthorized diff index must not create " + outside, outside.exists());
        try (ContentSession s = admin()) {
            assertFalse(s.getLatestRoot().getTree("/oak:index/diff.index").exists());
        }
    }

    @Test
    public void authorizedDiffIndexExpansionCanOpenFileIndex() throws Exception {
        createContent();
        createDiffIndex();
        File outside = new File(temporaryFolder.newFolder("outerDiffOk"), "fileIdx");
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            writeDiffJson(r.getTree("/oak:index/diff.index"), fileIndexDiff(outside), "2026-01-02T00:00:00.000Z");
            r.commit();
        }
        assertTrue("authorized diff index expansion must open file index at " + outside, outside.exists());
    }

    private void prepareRootSyncIndexWithVictims() throws Exception {
        grantAnonymousRead();
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            LuceneIndexDefinitionBuilder b = new LuceneIndexDefinitionBuilder();
            b.indexRule("nt:base").property("foo").propertyIndex();
            Tree idx = r.getTree("/oak:index").addChild("rootSyncFoo");
            b.build(idx);
            // purely synchronous: written through the IndexCopier (copy-on-write local cache)
            idx.removeProperty("async");
            r.commit();
        }
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            for (String name : new String[]{"a", "d", "m", "victim", "z", "nested"}) {
                Tree n = r.getTree("/").addChild(name);
                n.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
                n.setProperty("foo", name);
            }
            Tree doc = r.getTree("/victim").addChild("doc");
            doc.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            doc.setProperty("foo", "victimDoc");
            r.commit();
        }
        List<String> populated = listFiles(indexRootDir);
        assertTrue("sync index must have written a local cache: " + populated,
                populated.stream().anyMatch(f -> f.toLowerCase(Locale.ROOT).contains("rootsyncfoo")));
    }

    private static void stageNestedIndexDef(Root root, String parentPath, String name) {
        Tree oakIndex = root.getTree(parentPath).addChild(INDEX_DEFINITIONS_NAME);
        oakIndex.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
        Tree idx = oakIndex.addChild(name);
        idx.setProperty(JcrConstants.JCR_PRIMARYTYPE, "oak:QueryIndexDefinition", Type.NAME);
        idx.setProperty("type", "lucene");
        idx.setProperty("reindex", true);
    }

    @Test
    public void deniedNestedDefinitionMustNotLetAncestorIndexWriteFiles() throws Exception {
        prepareRootSyncIndexWithVictims();
        setAnonymousAcl("/", true, "jcr:write");
        setAnonymousAcl("/", true, "rep:indexDefinitionManagement");
        setAnonymousAcl("/nested", false, "jcr:write");
        setAnonymousAcl("/nested", false, "rep:indexDefinitionManagement");
        List<String> evicted;
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            evicted = evictAndStageNested(r);
            assertAccessViolation(r);
        }
        assertTrue(existsAsAdmin("/victim/doc"));
        for (String name : new String[]{"a", "d", "m", "z"}) {
            assertTrue(existsAsAdmin("/" + name));
        }
        assertEquals("denied commit must not let the ancestor index write local files",
                evicted, listFiles(indexRootDir));
    }

    @Test
    public void authorizedNestedDefinitionLetsAncestorIndexWriteFiles() throws Exception {
        prepareRootSyncIndexWithVictims();
        List<String> evicted;
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            evicted = evictAndStageNested(r);
            r.commit();
        }
        assertTrue(existsAsAdmin("/victim"));
        assertFalse(existsAsAdmin("/victim/doc"));
        for (String name : new String[]{"a", "d", "m", "z"}) {
            assertFalse(existsAsAdmin("/" + name));
        }
        List<String> after = listFiles(indexRootDir);
        assertNotEquals("authorized commit must let the ancestor index write local files", evicted, after);
        assertTrue("ancestor rootSyncFoo must re-create its local cache: " + after,
                after.stream().anyMatch(f -> f.toLowerCase(Locale.ROOT).contains("rootsyncfoo")));
    }

    private List<String> evictAndStageNested(Root r) throws IOException {
        File[] children = indexRootDir.listFiles();
        assertNotNull(children);
        for (File child : children) {
            if (!baseline.contains(child.getName() + "/")) {
                try (Stream<Path> walk = Files.walk(child.toPath())) {
                    for (Path path : (Iterable<Path>) walk.sorted(Comparator.reverseOrder())::iterator) {
                        Files.delete(path);
                    }
                }
            }
        }
        List<String> evicted = listFiles(indexRootDir);
        assertEquals("eviction must restore the IndexCopier baseline", baseline, evicted);
        // deletions across several siblings: at least one is diffed before /nested regardless of hash order
        r.getTree("/victim/doc").remove();
        for (String name : new String[]{"a", "d", "m", "z"}) {
            assertTrue(r.getTree("/" + name).remove());
        }
        stageNestedIndexDef(r, "/nested", "nestedDenied");
        return evicted;
    }

    @Test
    public void disablingEarlyIndexAuthPreflightRetainsFinalAuthorization() throws Exception {
        FeatureToggle toggle = WhiteboardUtils.getServices(wb, FeatureToggle.class).stream()
                .filter(t -> "FT_OAK-12606".equals(t.getName()))
                .findFirst().orElseThrow();
        boolean previous = toggle.isEnabled();
        assertTrue("early index authorization must be enabled by default", previous);
        toggle.setEnabled(false);
        try {
            createContent();
            setAnonymousAcl("/", true, "jcr:write");
            setAnonymousAcl("/", true, "rep:indexDefinitionManagement");
            setAnonymousAcl("/content", false, "jcr:write");
            setAnonymousAcl("/content", false, "rep:indexDefinitionManagement");
            File outside = new File(temporaryFolder.newFolder("toggleOff"), "nestedDenied");
            try (ContentSession s = anonymous()) {
                Root r = s.getLatestRoot();
                stageFileIndex(r, "/content", "nestedDenied", outside);
                try {
                    r.commit();
                    fail("commit must be rejected");
                } catch (CommitFailedException e) {
                    assertTrue(e.isAccessViolation());
                }
            }
            // observable effect of the toggle: without the pre-flight the editor runs before rejection
            assertTrue("toggle off must skip the early pre-flight", outside.exists());
        } finally {
            toggle.setEnabled(previous);
        }
    }

    @Test
    public void rejectedAsyncLuceneIndexCreatesNoLocalFiles() throws Exception {
        createContent();
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            stageIndexDef(r, "asyncIdx", true);
            assertAccessViolation(r);
        }
        assertFalse(existsAsAdmin("/content/oak:index/asyncIdx"));
        List<String> files = listFiles(indexRootDir);
        assertEquals("rejected async index must create nothing beyond the IndexCopier baseline " + baseline,
                baseline, files);
    }

    @Test
    public void rejectedContentCommitWithNrtIndex() throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Tree content = r.getTree("/").addChild("content");
            content.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            r.commit();
            AccessControlManager acm = securityProvider.getConfiguration(AuthorizationConfiguration.class)
                    .getAccessControlManager(r, NamePathMapper.DEFAULT);
            JackrabbitAccessControlList acl = (JackrabbitAccessControlList)
                    acm.getApplicablePolicies("/").nextAccessControlPolicy();
            acl.addAccessControlEntry(EveryonePrincipal.getInstance(),
                    new Privilege[]{acm.privilegeFromName("jcr:read")});
            acm.setPolicy("/", acl);
            r.commit();
            LuceneIndexDefinitionBuilder b = new LuceneIndexDefinitionBuilder();
            b.indexRule("nt:base").property("foo").propertyIndex();
            Tree idx = r.getTree("/oak:index").addChild("nrtIdx");
            b.build(idx);
            TestUtil.enableIndexingMode(idx, FulltextIndexConstants.IndexingMode.NRT);
            r.commit();
            content.addChild("seed").setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            r.getTree("/content/seed").setProperty("foo", "bar");
            r.commit();
        }
        AsyncIndexUpdate async = (AsyncIndexUpdate) WhiteboardUtils.getService(wb, Runnable.class,
                (Predicate<Runnable>) input -> input instanceof AsyncIndexUpdate);
        assertNotNull(async);
        async.run();
        assertFalse(async.isFailing());

        // control: an admin commit after async indexing does reach the queue
        int queuedBefore = queue.added.size();
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Tree t = r.getTree("/content").addChild("allowedDoc");
            t.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            t.setProperty("foo", "allowed");
            r.commit();
        }
        int controlSync = queue.sync.size();
        assertEquals(List.of("/content/allowedDoc"), queue.added.subList(queuedBefore, queue.added.size()).stream()
                .map(LuceneDoc::getDocPath).collect(Collectors.toList()));

        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            // anonymous cannot write: use the staged add only to trigger the validator
            Tree t = r.getTree("/content").addChild("deniedDoc");
            t.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            t.setProperty("foo", "secret-uncommitted");
            assertAccessViolation(r);
        }
        assertFalse(existsAsAdmin("/content/deniedDoc"));
        assertEquals(0, queue.sync.size() - controlSync);
        // known limitation: content-only commits are queued before they are validated, so
        // /content/deniedDoc is in queue.added; it must still not show up in query results

        queue.scheduleQueuedDocsProcessing();
        clock.waitUntil(clock.getTime() + TimeUnit.SECONDS.toMillis(1) + 1);
        assertEquals("rejected commit's content must not become queryable",
                List.of(), queryFoo("secret-uncommitted"));
        assertEquals(List.of("/content/allowedDoc"), queryFoo("allowed"));
    }

    private void grantAnonymousRead() throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            AccessControlManager acm = securityProvider.getConfiguration(AuthorizationConfiguration.class)
                    .getAccessControlManager(r, NamePathMapper.DEFAULT);
            JackrabbitAccessControlList acl = (JackrabbitAccessControlList)
                    acm.getApplicablePolicies("/").nextAccessControlPolicy();
            acl.addAccessControlEntry(EveryonePrincipal.getInstance(),
                    new Privilege[]{acm.privilegeFromName("jcr:read")});
            acm.setPolicy("/", acl);
            r.commit();
        }
    }

    private void createFooIndex(String name, boolean nrt) throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            LuceneIndexDefinitionBuilder b = new LuceneIndexDefinitionBuilder();
            b.indexRule("nt:base").property("foo").propertyIndex();
            Tree idx = r.getTree("/oak:index").addChild(name);
            b.build(idx);
            if (nrt) {
                TestUtil.enableIndexingMode(idx, FulltextIndexConstants.IndexingMode.NRT);
            }
            r.commit();
        }
    }

    private void addFooNode(String name, String val) throws Exception {
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Tree c = r.getTree("/");
            if (!c.hasChild("content")) {
                c = c.addChild("content");
                c.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            }
            Tree n = r.getTree("/content").addChild(name);
            n.setProperty(JcrConstants.JCR_PRIMARYTYPE, "nt:unstructured", Type.NAME);
            n.setProperty("foo", val);
            r.commit();
        }
    }

    private void runAsync() {
        AsyncIndexUpdate async = (AsyncIndexUpdate) WhiteboardUtils.getService(wb, Runnable.class,
                (Predicate<Runnable>) input -> input instanceof AsyncIndexUpdate);
        assertNotNull(async);
        async.run();
        assertFalse(async.isFailing());
    }

    /** Index-only query as admin (traversal fails, so the Lucene index must answer). */
    private List<String> queryFoo(String val) throws Exception {
        qeSettings.setFailTraversal(true);
        try (ContentSession s = admin()) {
            Root r = s.getLatestRoot();
            Result res = r.getQueryEngine().executeQuery(
                    "select [jcr:path] from [nt:base] where [foo] = '" + val + "'",
                    "JCR-SQL2", QueryEngine.NO_BINDINGS, QueryEngine.NO_MAPPINGS);
            List<String> out = new ArrayList<>();
            for (ResultRow row : res.getRows()) {
                out.add(row.getPath());
            }
            return out;
        } finally {
            qeSettings.setFailTraversal(false);
        }
    }

    private void removeAsAnonymousRejected(String path) throws Exception {
        try (ContentSession s = anonymous()) {
            Root r = s.getLatestRoot();
            assertTrue(r.getTree(path).exists());
            r.getTree(path).remove();
            assertAccessViolation(r);
        }
    }

    @Test
    public void rejectedDeleteOnExistingSyncLuceneIndexKeepsNodeQueryable() throws Exception {
        grantAnonymousRead();
        createFooIndex("syncFoo", false);
        addFooNode("existingDoc", "keepme");
        assertEquals(List.of("/content/existingDoc"), queryFoo("keepme"));

        removeAsAnonymousRejected("/content/existingDoc");

        assertTrue(existsAsAdmin("/content/existingDoc"));
        assertEquals(List.of("/content/existingDoc"), queryFoo("keepme"));
    }

    /**
     * Known limitation: the early authorization pre-flight only runs when an {@code oak:index} definition
     * changes. A rejected content-only commit still lets existing sync Lucene editors write local files
     * before the PermissionValidator rejects it. Tracked as a follow-up to OAK-12606.
     */
    @Ignore("OAK-12606 follow-up: content-only rejected commits leave sync Lucene local files")
    @Test
    public void rejectedContentCommitLeavesNoSyncLuceneLocalFiles() throws Exception {
        grantAnonymousRead();
        createFooIndex("syncFoo", false);
        addFooNode("existingDoc", "keepme");
        List<String> filesBefore = listFiles(indexRootDir);

        removeAsAnonymousRejected("/content/existingDoc");

        assertEquals(filesBefore, listFiles(indexRootDir));
    }

    @Test
    public void rejectedDeleteOnExistingNrtIndex() throws Exception {
        grantAnonymousRead();
        createFooIndex("nrtFoo", true);
        addFooNode("seed", "seedval");
        runAsync();
        addFooNode("recentNrtDoc", "recentval");
        clock.waitUntil(clock.getTime() + TimeUnit.SECONDS.toMillis(1) + 1);
        assertEquals(List.of("/content/recentNrtDoc"), queryFoo("recentval"));
        int docsBefore = queue.added.size();
        int syncBefore = queue.sync.size();

        removeAsAnonymousRejected("/content/recentNrtDoc");

        assertTrue(existsAsAdmin("/content/recentNrtDoc"));
        List<LuceneDoc> delta = new ArrayList<>(queue.added.subList(docsBefore, queue.added.size()));
        boolean deleteQueued = delta.stream().anyMatch(d -> d.delete && "/content/recentNrtDoc".equals(d.getDocPath()));
        clock.waitUntil(clock.getTime() + TimeUnit.SECONDS.toMillis(1) + 1);
        List<String> after = queryFoo("recentval");
        // Observed truth: a rejected REMOVE never reaches DocumentQueue and the NRT result is unchanged.
        assertFalse(deleteQueued);
        assertEquals(0, queue.sync.size() - syncBefore);
        assertEquals(List.of("/content/recentNrtDoc"), after);
    }

    @Test
    public void copyOnReadAndCopyOnWriteIsolatePreExistingLocalFiles() throws Exception {
        File localDir = temporaryFolder.newFolder("local");
        Files.write(new File(localDir, "secret.txt").toPath(), "secret".getBytes(StandardCharsets.UTF_8));

        NodeBuilder idxBuilder = new MemoryNodeStore().getRoot().builder();
        LuceneIndexDefinition defn = new LuceneIndexDefinition(
                idxBuilder.getNodeState(), idxBuilder.getNodeState(), "/oak:index/x");
        Directory remote = new OakDirectory(idxBuilder, defn, false);

        try (Directory local = FSDirectory.open(localDir);
             CopyOnReadDirectory cor = new CopyOnReadDirectory(copier, remote, local, false, "/oak:index/x", ExecutorUtils.directExecutor())) {
            assertTrue("local precondition", local.fileExists("secret.txt"));
            assertFalse(cor.fileExists("secret.txt"));
            try {
                cor.openInput("secret.txt", IOContext.READ);
                fail("expected IOException");
            } catch (FileNotFoundException | NoSuchFileException expected) {
                // ok
            }
            assertFalse(remote.fileExists("secret.txt"));
        }

        File localDir2 = temporaryFolder.newFolder("local2");
        Files.write(new File(localDir2, "secret.txt").toPath(), "secret".getBytes(StandardCharsets.UTF_8));
        try (Directory local = FSDirectory.open(localDir2)) {
            try (CopyOnWriteDirectory cow = new CopyOnWriteDirectory(copier, remote, local, false, "/oak:index/x", ExecutorUtils.directExecutor());
                 IndexOutput out = cow.createOutput("_0.si", IOContext.DEFAULT)) {
                out.writeBytes(new byte[]{1, 2, 3}, 3);
            }
            assertTrue(remote.fileExists("_0.si"));
            assertFalse(remote.fileExists("secret.txt"));
        } finally {
            remote.close();
        }
    }
}
