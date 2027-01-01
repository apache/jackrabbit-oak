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

package org.apache.jackrabbit.oak.spi.blob.data;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests identifier validation in {@link FileDataStore}.
 */
public class FileDataStoreIdentifierValidationTest {

    private static final byte[] CONTENT = {1, 2, 3};

    /**
     * The three directory-level prefixes of this identifier resolve to the parent of the
     * data store directory, so the full identifier points at {@code <grandparent>/outside}.
     */
    private static final String ESCAPING_IDENTIFIER = "../././outside";

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private FileDataStore dataStore;
    private File outsideFile;

    @Before
    public void setUp() throws Exception {
        File dataStoreDirectory = new File(temporaryFolder.newFolder("parent"), "datastore");
        outsideFile = new File(temporaryFolder.getRoot(), "outside");
        Files.write(outsideFile.toPath(), "outside the data store".getBytes(StandardCharsets.UTF_8));
        dataStore = new FileDataStore();
        dataStore.setPath(dataStoreDirectory.getAbsolutePath());
        dataStore.init(temporaryFolder.getRoot().getAbsolutePath());
    }

    @After
    public void tearDown() throws Exception {
        dataStore.close();
    }

    @Test
    public void rejectsTraversalIdentifierInsteadOfReadingOutsideFile() throws Exception {
        assertInvalidIdentifier(ESCAPING_IDENTIFIER);
    }

    @Test
    public void rejectsTraversalIdentifierInsteadOfDeletingOutsideFile() throws Exception {
        Assert.assertThrows(DataStoreException.class,
                () -> dataStore.deleteRecord(new DataIdentifier(ESCAPING_IDENTIFIER)));
        Assert.assertTrue("file outside the data store was deleted", outsideFile.exists());
    }

    @Test
    public void rejectsBackslashIdentifier() {
        assertInvalidIdentifier("aabbcc\\..\\outside");
    }

    @Test
    public void rejectsShortIdentifier() {
        assertInvalidIdentifier("aabbc");
    }

    @Test
    public void rejectsEmptyIdentifier() {
        assertInvalidIdentifier("");
    }

    @Test
    public void rejectsNonHexIdentifier() {
        assertInvalidIdentifier("aabbccg");
    }

    @Test
    public void readsAndDeletesIdentifierCreatedByDataStore() throws Exception {
        DataRecord added = dataStore.addRecord(new ByteArrayInputStream(CONTENT));

        DataRecord stored = dataStore.getRecordIfStored(added.getIdentifier());
        Assert.assertNotNull(stored);
        try (InputStream stream = stored.getStream()) {
            Assert.assertArrayEquals(CONTENT, stream.readAllBytes());
        }

        dataStore.deleteRecord(added.getIdentifier());
        Assert.assertNull(dataStore.getRecordIfStored(added.getIdentifier()));
    }

    private void assertInvalidIdentifier(String identifier) {
        DataStoreException exception = Assert.assertThrows(DataStoreException.class,
                () -> dataStore.getRecordIfStored(new DataIdentifier(identifier)));
        Assert.assertEquals("Invalid data store identifier", exception.getMessage());
    }
}
