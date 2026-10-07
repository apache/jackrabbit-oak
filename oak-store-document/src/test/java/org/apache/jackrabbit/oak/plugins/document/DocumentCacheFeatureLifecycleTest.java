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

import java.io.File;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.sql.DataSource;

import org.apache.jackrabbit.oak.cache.api.Cache;
import org.apache.jackrabbit.oak.cache.impl.caffeine.CaffeineCacheAdapter;
import org.apache.jackrabbit.oak.cache.impl.lirs.LirsLoadingCacheAdapter;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.apache.jackrabbit.oak.stats.StatisticsProvider;
import org.apache.sling.testing.mock.osgi.MockOsgi;
import org.apache.sling.testing.mock.osgi.junit.OsgiContext;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;
import org.osgi.framework.BundleContext;
import org.osgi.service.component.ComponentContext;

/** Tests the registered cache toggle in {@link DocumentNodeStoreService}. */
public class DocumentCacheFeatureLifecycleTest {
    @Rule
    public OsgiContext context = new OsgiContext();

    @Rule
    public TemporaryFolder folder = new TemporaryFolder(new File("target"));

    /** Existing caches retain their policy and a restarted service preserves the toggle state. */
    @Test
    public void registeredToggleIsSampledAtConstructionAndSurvivesReactivation() throws Exception {
        JdbcConnectionPool dataSource = JdbcConnectionPool.create(
                "jdbc:h2:" + folder.newFolder().getAbsolutePath() + "/repository", "sa", "");
        DocumentNodeStoreService service = null;
        boolean previous = DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.get();
        boolean previousAsync = DocumentNodeStoreBuilder.FT_DOCUMENT_CACHE_ASYNC_MAINTENANCE_ENABLED.getAndSet(false);
        try {
            context.registerService(StatisticsProvider.class, StatisticsProvider.NOOP);
            context.registerInjectActivateService(new DocumentNodeStoreService.Preset());
            context.registerService(DataSource.class, dataSource, Collections.singletonMap("datasource.name", "oak"));
            Map<String, Object> config = new HashMap<>();
            config.put("documentStoreType", "RDB");
            config.put("persistentCache", "-");
            config.put("journalCache", "-");
            config.put("repository.home", folder.newFolder().getAbsolutePath());
            MockOsgi.setConfigForPid(context.bundleContext(), DocumentNodeStoreService.class.getName(), config);
            service = activateService();
            boolean startupOptIn = Boolean.getBoolean("oak.documentMK.caffeineCache");
            Assert.assertEquals(startupOptIn, toggle().isEnabled());
            Class<?> fallbackCache = Boolean.getBoolean("oak.documentMK.guavaCache")
                    ? CaffeineCacheAdapter.class : LirsLoadingCacheAdapter.class;
            Assert.assertFalse(asyncToggle().isEnabled());
            asyncToggle().setEnabled(true);
            Cache<PathRev, DocumentNodeState> existing = context.getService(DocumentNodeStore.class).getNodeCache();
            Assert.assertEquals(startupOptIn ? CaffeineCacheAdapter.class : fallbackCache, existing.getClass());
            toggle().setEnabled(!startupOptIn);
            Assert.assertSame(existing, context.getService(DocumentNodeStore.class).getNodeCache());
            MockOsgi.deactivate(service, context.bundleContext());
            service = null;
            Assert.assertFalse(Arrays.stream(context.getServices(FeatureToggle.class, null))
                    .anyMatch(candidate -> DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE.equals(candidate.getName())));
            Assert.assertFalse(Arrays.stream(context.getServices(FeatureToggle.class, null))
                    .anyMatch(candidate -> DocumentNodeStoreBuilder.FT_DOCUMENT_CACHE_ASYNC_MAINTENANCE
                            .equals(candidate.getName())));
            service = activateService();
            Assert.assertEquals(!startupOptIn, toggle().isEnabled());
            Assert.assertTrue(asyncToggle().isEnabled());
            Assert.assertEquals(startupOptIn ? fallbackCache : CaffeineCacheAdapter.class,
                    context.getService(DocumentNodeStore.class).getNodeCache().getClass());
        } finally {
            if (service != null) {
                MockOsgi.deactivate(service, context.bundleContext());
            }
            dataSource.dispose();
            DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE_ENABLED.set(previous);
            DocumentNodeStoreBuilder.FT_DOCUMENT_CACHE_ASYNC_MAINTENANCE_ENABLED.set(previousAsync);
        }
    }

    /** Failed activation must not leave the new feature toggle registered. */
    @Test
    public void failedActivationDoesNotLeakCacheFeature() throws Exception {
        context.registerService(StatisticsProvider.class, StatisticsProvider.NOOP);
        context.registerInjectActivateService(new DocumentNodeStoreService.Preset());
        Map<String, Object> config = new HashMap<>();
        config.put("documentStoreType", "MONGO");
        config.put("leaseCheckMode", "INVALID");
        config.put("repository.home", folder.newFolder().getAbsolutePath());
        BundleContext bundleContext = context.bundleContext();
        MockOsgi.setConfigForPid(bundleContext, DocumentNodeStoreService.class.getName(), config);
        DocumentNodeStoreService service = new DocumentNodeStoreService();
        try {
            MockOsgi.injectServices(service, bundleContext);
            RuntimeException failure = Assert.assertThrows(RuntimeException.class,
                    () -> MockOsgi.activate(service, bundleContext));
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            Assert.assertTrue(cause instanceof IllegalArgumentException);
            Assert.assertTrue(cause.getMessage().contains("INVALID"));
            Assert.assertFalse("Failed activation must not leave a cache toggle behind",
                    Arrays.stream(context.getServices(FeatureToggle.class, null))
                            .anyMatch(candidate -> DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE.equals(candidate.getName())));
        } finally {
            MockOsgi.deactivate(service, context.bundleContext());
        }
    }

    /** Data sources arriving during activation must wait for the RDB configuration to be ready. */
    @Test
    public void dataSourcesCannotStartStoreDuringActivationSetup() throws Exception {
        JdbcConnectionPool dataSource = JdbcConnectionPool.create(
                "jdbc:h2:" + folder.newFolder().getAbsolutePath() + "/repository", "sa", "");
        context.registerService(StatisticsProvider.class, StatisticsProvider.NOOP);
        context.registerInjectActivateService(new DocumentNodeStoreService.Preset());
        Map<String, Object> properties = new HashMap<>();
        properties.put("documentStoreType", "RDB");
        properties.put("mongouri", "invalid-mongo-uri");
        properties.put("persistentCache", "-");
        properties.put("journalCache", "-");
        properties.put("repository.home", folder.newFolder().getAbsolutePath());
        BundleContext bundleContext = context.bundleContext();
        MockOsgi.setConfigForPid(bundleContext, DocumentNodeStoreService.class.getName(), properties);
        Configuration configuration = (Configuration) Proxy.newProxyInstance(
                Configuration.class.getClassLoader(), new Class<?>[] {Configuration.class},
                (proxy, method, args) -> properties.getOrDefault(method.getName().replace('_', '.'), method.getDefaultValue()));
        DocumentNodeStoreService service = new DocumentNodeStoreService();
        MockOsgi.injectServices(service, bundleContext);
        ComponentContext activationContext = Mockito.spy(MockOsgi.newComponentContext(bundleContext, properties));
        AtomicBoolean bound = new AtomicBoolean();
        Mockito.doAnswer(invocation -> {
            if (bound.compareAndSet(false, true)) {
                service.bindDataSource(dataSource);
                service.bindBlobDataSource(dataSource);
            }
            return bundleContext;
        }).when(activationContext).getBundleContext();
        try {
            service.activate(activationContext, configuration);
            DocumentNodeStore store = context.getService(DocumentNodeStore.class);
            Assert.assertNotNull(store);
            FeatureToggle legacyToggle = Arrays.stream(context.getServices(FeatureToggle.class, null))
                    .filter(candidate -> DocumentNodeStoreService.FT_NAME_LEGACY_UNRESOLVED_LAST_REV
                            .equals(candidate.getName()))
                    .findFirst().orElseThrow(() -> new AssertionError("Legacy feature toggle is not registered"));
            legacyToggle.setEnabled(true);
            Assert.assertTrue("The store must use the feature created before its activation",
                    store.isLegacyUnresolvedLastRev());
            try (Connection connection = dataSource.getConnection();
                    ResultSet tables = connection.getMetaData().getTables(null, null, "NODES", null)) {
                Assert.assertTrue("The configured RDB data source must contain the node table", tables.next());
            }
        } finally {
            MockOsgi.deactivate(service, bundleContext);
            dataSource.dispose();
        }
    }

    private DocumentNodeStoreService activateService() {
        DocumentNodeStoreService service = new DocumentNodeStoreService();
        MockOsgi.injectServices(service, context.bundleContext());
        MockOsgi.activate(service, context.bundleContext());
        return service;
    }

    private FeatureToggle toggle() {
        return Arrays.stream(context.getServices(FeatureToggle.class, null))
                .filter(candidate -> DocumentNodeStoreBuilder.FT_CAFFEINE_CACHE.equals(candidate.getName()))
                .findFirst().orElseThrow(() -> new AssertionError("Cache feature toggle is not registered"));
    }

    private FeatureToggle asyncToggle() {
        return Arrays.stream(context.getServices(FeatureToggle.class, null))
                .filter(candidate -> DocumentNodeStoreBuilder.FT_DOCUMENT_CACHE_ASYNC_MAINTENANCE
                        .equals(candidate.getName()))
                .findFirst().orElseThrow(() -> new AssertionError("Async cache maintenance toggle is not registered"));
    }
}
