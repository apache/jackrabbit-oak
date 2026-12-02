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

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

import org.apache.jackrabbit.oak.commons.pio.Closer;
import org.apache.jackrabbit.oak.segment.spi.persistence.persistentcache.PersistentCache;

public enum PersistentCacheType {
    LEGACY, SYNC, ASYNC;

    public static PersistentCacheType fromString(String value) {
        return valueOf(value.toUpperCase(Locale.ROOT));
    }

    /** Creates the selected disk cache and registers it with its owner's closer. */
    public PersistentCache newCache(Path directory, int sizeMb, DiskCacheIOMonitor monitor, Closer closer)
            throws IOException {
        if (this != LEGACY && directory.toString().isBlank()) {
            throw new IllegalArgumentException("An explicit cache directory is required for a V2 disk cache");
        }
        return switch (this) {
            case LEGACY -> closer.register(new PersistentDiskCache(directory.toFile(), sizeMb, monitor));
            case SYNC -> closer.register(new PersistentDiskCacheV2Sync(directory, sizeMb, monitor));
            case ASYNC -> closer.register(new PersistentDiskCacheV2Async(directory, sizeMb, monitor));
        };
    }
}
