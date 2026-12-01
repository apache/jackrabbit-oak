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
package org.apache.jackrabbit.oak.run;

import org.apache.jackrabbit.oak.segment.azure.tool.AzureCompact;
import org.apache.jackrabbit.oak.segment.remote.persistentcache.PersistentCacheType;
import org.junit.Test;
import org.mockito.MockedStatic;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CompactCommandTest {
    @Test
    public void selectsLegacyByDefaultAndAcceptsBothV2ModesIgnoringCase() throws Exception {
        assertCacheType(PersistentCacheType.LEGACY, "az:source", "--target-path", "az:target",
                "--persistent-cache-path", "cache");
        assertCacheType(PersistentCacheType.SYNC, "az:source", "--target-path", "az:target",
                "--persistent-cache-path", "cache", "--persistent-cache-type", "SYNC");
        assertCacheType(PersistentCacheType.ASYNC, "az:source", "--target-path", "az:target",
                "--persistent-cache-path", "cache", "--persistent-cache-type", "aSyNc");
    }

    @Test
    public void rejectsInvalidCacheTypeUsage() throws Exception {
        CompactCommand command = new CompactCommand();
        assertEquals(-1, command.run("store", "--persistent-cache-path", "cache", "--persistent-cache-type", "sync"));
        assertEquals(-1, command.run("aws:store", "--persistent-cache-path", "cache", "--persistent-cache-type", "sync"));
        assertEquals(-1, command.run("az:source", "--target-path", "az:target", "--persistent-cache-type", "sync"));
        assertEquals(-1, command.run("az:source", "--target-path", "az:target", "--persistent-cache-path", "cache",
                "--persistent-cache-type", "unknown"));
    }

    private static void assertCacheType(PersistentCacheType expected, String... args) throws Exception {
        AzureCompact.Builder builder = mock(AzureCompact.Builder.class, RETURNS_SELF);
        AzureCompact compact = mock(AzureCompact.class);
        when(builder.build()).thenReturn(compact);
        try (MockedStatic<AzureCompact> azureCompact = mockStatic(AzureCompact.class)) {
            azureCompact.when(AzureCompact::builder).thenReturn(builder);
            assertEquals(0, new CompactCommand().run(args));
            verify(builder).withPersistentCacheType(expected);
            verify(builder).withPersistentCachePath("cache");
            verify(builder).withPersistentCacheSizeGb(50);
            verify(compact).run();
        }
    }
}
