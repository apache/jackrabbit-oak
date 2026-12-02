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
package org.apache.jackrabbit.oak.segment.remote.persistentcache;

import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.jackrabbit.oak.api.jmx.CacheStatsMBean;
import org.apache.jackrabbit.oak.segment.spi.persistence.persistentcache.PersistentCache;
import org.apache.jackrabbit.oak.spi.toggle.FeatureToggle;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceRegistration;
import org.osgi.service.component.ComponentContext;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_MOCKS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class RemotePersistentCacheServiceTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void registersLegacyByDefault() throws Exception {
        String defaultType = (String) Configuration.class.getMethod("diskCacheType").getDefaultValue();
        assertRegisteredCache(defaultType, PersistentDiskCache.class);
    }

    @Test
    public void registersV2ModesAndClosesThemOnDeactivation() throws Exception {
        assertRegisteredCache("sYnC", PersistentDiskCacheV2Sync.class);
        assertRegisteredCache("async", PersistentDiskCacheV2Async.class);
    }

    @Test
    public void rejectsV2WithRedisBeforeCreatingTheCache() throws Exception {
        BundleContext bundleContext = mock(BundleContext.class);
        Path directory = folder.getRoot().toPath().resolve("cache");
        for (String type : new String[] {"SYNC", "ASYNC"}) {
            Configuration config = diskConfig(type, directory);
            when(config.redisCacheEnabled()).thenReturn(true);
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> new RemotePersistentCacheService().activate(context(bundleContext), config));
            assertTrue(error.getMessage().contains("diskCacheType=LEGACY"));
        }
        assertFalse(Files.exists(directory));
        verifyNoInteractions(bundleContext);
    }

    @Test
    public void requiresAnExplicitDirectoryForV2() {
        BundleContext bundleContext = mock(BundleContext.class);
        Configuration config = mock(Configuration.class);
        when(config.diskCacheEnabled()).thenReturn(true);
        when(config.diskCacheType()).thenReturn("SYNC");
        // A missing directory would point the real cache at the process working directory.
        try (MockedConstruction<PersistentDiskCacheV2Sync> cache = mockConstruction(PersistentDiskCacheV2Sync.class)) {
            for (String directory : new String[] {"", "  "}) {
                when(config.diskCacheDirectory()).thenReturn(directory);
                IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                        () -> new RemotePersistentCacheService().activate(context(bundleContext), config));
                assertTrue(error.getMessage().contains("explicit cache directory"));
            }
            assertTrue(cache.constructed().isEmpty());
        }
        verifyNoInteractions(bundleContext);
    }

    private void assertRegisteredCache(String type, Class<? extends PersistentCache> expected) throws Exception {
        BundleContext bundleContext = mock(BundleContext.class, RETURNS_MOCKS);
        ServiceRegistration<?> registration = mock(ServiceRegistration.class);
        doReturn(registration).when(bundleContext)
                .registerService(eq(PersistentCache.class), any(PersistentCache.class), any());
        RemotePersistentCacheService service = new RemotePersistentCacheService();
        Path directory = folder.newFolder().toPath();
        service.activate(context(bundleContext), diskConfig(type, directory));
        ArgumentCaptor<PersistentCache> cache = ArgumentCaptor.forClass(PersistentCache.class);
        try {
            verify(bundleContext).registerService(eq(PersistentCache.class), cache.capture(), any());
            assertEquals(expected, cache.getValue().getClass());
            verify(bundleContext).registerService(eq(CacheStatsMBean.class), eq(cache.getValue().getCacheStats()), any());
            if (expected == PersistentDiskCache.class) {
                verify(bundleContext).registerService(eq(FeatureToggle.class), any(FeatureToggle.class), any());
            } else {
                verify(bundleContext, never()).registerService(eq(FeatureToggle.class), any(FeatureToggle.class), any());
            }
        } finally {
            service.deactivate();
        }
        verify(registration).unregister();
        if (expected != PersistentDiskCache.class) {
            assertThrows(IllegalStateException.class, () -> cache.getValue().containsSegment(0, 0));
        }
    }

    private static ComponentContext context(BundleContext bundleContext) {
        ComponentContext context = mock(ComponentContext.class);
        when(context.getBundleContext()).thenReturn(bundleContext);
        return context;
    }

    private static Configuration diskConfig(String type, Path directory) {
        Configuration config = mock(Configuration.class);
        when(config.diskCacheEnabled()).thenReturn(true);
        when(config.diskCacheType()).thenReturn(type);
        when(config.diskCacheDirectory()).thenReturn(directory.toString());
        when(config.diskCacheMaxSizeMB()).thenReturn(1);
        return config;
    }
}
