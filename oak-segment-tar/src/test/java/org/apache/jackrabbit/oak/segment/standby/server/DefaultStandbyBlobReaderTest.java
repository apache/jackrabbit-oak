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

package org.apache.jackrabbit.oak.segment.standby.server;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.apache.commons.io.IOUtils;
import org.apache.jackrabbit.oak.plugins.blob.datastore.DataStoreBlobStore;
import org.apache.jackrabbit.oak.spi.blob.BlobStore;
import org.apache.jackrabbit.oak.spi.blob.data.FileDataStore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class DefaultStandbyBlobReaderTest {

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder(new File("target"));

    @Test
    public void shouldAlwaysReturnNullWithoutBlobStore() throws Exception {
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(null);
        assertNull(r.readBlob("id"));
    }

    @Test
    public void shouldReturnNullIfBlobDoesNotExist() throws Exception {
        BlobStore s = mock(BlobStore.class);
        when(s.getInputStream("id")).thenThrow(new IOException("blob not found"));
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);
        assertNull(r.readBlob("id"));
    }

    @Test
    public void shouldReturnNegativeLengthIfBlobIsUnreadable() throws Exception {
        BlobStore s = mock(BlobStore.class);
        when(s.getBlobLength("id")).thenReturn(-1L);
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);
        assertEquals(-1L, r.getBlobLength("id"));
    }

    @Test
    public void shouldReturnBlobContent() throws Exception {
        BlobStore s = mock(BlobStore.class);
        when(s.getInputStream("id")).thenReturn(new ByteArrayInputStream(new byte[]{1, 2, 3}));
        when(s.getBlobLength("id")).thenReturn(3L);
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);
        assertEquals(3, r.getBlobLength("id"));
        assertArrayEquals(new byte[]{1, 2, 3}, IOUtils.toByteArray(r.readBlob("id")));
    }

    @Test
    public void shouldRejectInvalidBlobIdsWithoutAccessingBlobStore() {
        BlobStore s = mock(BlobStore.class);
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);

        for (String blobId : new String[]{"path/to/blob", "path\\to\\blob",
                "..suffix", "aa..suffix", "aabb..suffix"}) {
            assertNull(r.readBlob(blobId));
            assertEquals(-1L, r.getBlobLength(blobId));
        }

        verifyNoInteractions(s);
    }

    @Test
    public void shouldReadBlobWithConsecutiveDotsOutsideDirectoryPrefixes() throws Exception {
        BlobStore s = mock(BlobStore.class);
        String blobId = "prefix..suffix";
        byte[] content = {1, 2, 3};
        when(s.getInputStream(blobId)).thenReturn(new ByteArrayInputStream(content));
        when(s.getBlobLength(blobId)).thenReturn((long) content.length);
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);

        assertEquals(content.length, r.getBlobLength(blobId));
        try (InputStream stream = r.readBlob(blobId)) {
            assertArrayEquals(content, IOUtils.toByteArray(stream));
        }
    }

    @Test
    public void shouldAllowBlobIdWithLengthSuffix() throws Exception {
        BlobStore s = mock(BlobStore.class);
        when(s.getInputStream("id#3")).thenReturn(new ByteArrayInputStream(new byte[]{1, 2, 3}));
        when(s.getBlobLength("id#3")).thenReturn(3L);
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(s);

        assertEquals(3, r.getBlobLength("id#3"));
        assertArrayEquals(new byte[]{1, 2, 3}, IOUtils.toByteArray(r.readBlob("id#3")));
    }

    @Test
    public void shouldNotServeFileOutsideFileDataStore() throws Exception {
        File outside = new File(folder.getRoot(), "outside");
        Files.write(outside.toPath(), "outside the data store".getBytes(StandardCharsets.UTF_8));
        FileDataStore fds = new FileDataStore();
        fds.setMinRecordLength(4092);
        fds.setPath(new File(folder.newFolder("parent"), "datastore").getAbsolutePath());
        fds.init(folder.getRoot().getAbsolutePath());
        DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(new DataStoreBlobStore(fds));

        // the directory-level prefixes of this id resolve to the parent of the data store directory
        for (String blobId : new String[]{"../././outside", "../././outside#22"}) {
            assertNull(r.readBlob(blobId));
            assertEquals(-1L, r.getBlobLength(blobId));
        }
    }

    @Test
    public void shouldTreatInvalidFileDataStoreIdAsMissing() throws Exception {
        FileDataStore fds = new FileDataStore();
        fds.init(folder.newFolder().getAbsolutePath());
        try (BlobStore store = new DataStoreBlobStore(fds)) {
            DefaultStandbyBlobReader r = new DefaultStandbyBlobReader(store);
            assertNull(r.readBlob("aabbccg"));
            assertEquals(-1L, r.getBlobLength("aabbccg"));
        }
    }

}
