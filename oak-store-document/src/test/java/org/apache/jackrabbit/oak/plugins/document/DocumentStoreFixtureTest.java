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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

import javax.sql.DataSource;

import org.apache.jackrabbit.oak.plugins.document.DocumentStoreFixture.RDBFixture;
import org.junit.Test;

import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests the lifecycle of {@link DocumentStoreFixture.RDBFixture}. */
public class DocumentStoreFixtureTest {

    @Test
    public void rdbFixtureCanBeReusedAfterDisposal() {
        RDBFixture fixture = new RDBFixture(
                "RDB-H2", "jdbc:h2:mem:" + UUID.randomUUID(), "sa", "");

        DataSource first = runFixtureCycle(fixture);
        assertThrows(SQLException.class, () -> {
            try (Connection ignored = first.getConnection()) {
                fail("The retired pool accepted a connection request");
            }
        });

        DataSource second = runFixtureCycle(fixture);

        assertNotSame(first, second);
    }

    private static DataSource runFixtureCycle(RDBFixture fixture) {
        try {
            assertTrue("The RDB fixture must be available at the start of each cycle", fixture.isAvailable());
            DocumentStore store = fixture.createDocumentStore();
            try {
                return fixture.getRDBDataSource();
            } finally {
                store.dispose();
            }
        } finally {
            fixture.dispose();
        }
    }
}
