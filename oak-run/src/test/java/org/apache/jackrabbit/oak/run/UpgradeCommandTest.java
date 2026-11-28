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

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import org.junit.Assert;
import org.junit.Test;

/**
 * Tests the migration guidance from {@link UpgradeCommand}.
 */
public class UpgradeCommandTest {

    /** Keeps the legacy runmode useful for both migration paths. */
    @Test
    public void directsUsersToTheRightMigrationTool() throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        try (PrintStream commandOut = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            System.setOut(commandOut);
            Main.main(new String[] {"upgrade"});
        } finally {
            System.setOut(originalOut);
        }

        String message = output.toString(StandardCharsets.UTF_8);
        Assert.assertTrue(message, message.contains("For Oak-to-Oak sidegrade, use the current oak-upgrade."));
        Assert.assertTrue(message, message.contains("For Jackrabbit Classic migration, download oak-upgrade from Oak 2.8.0:"));
        Assert.assertTrue(message, message.contains("https://repo.maven.apache.org/maven2/org/apache/jackrabbit/"
                + "oak-upgrade/2.8.0/oak-upgrade-2.8.0.jar"));
    }
}
