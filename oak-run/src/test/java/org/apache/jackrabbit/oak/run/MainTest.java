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

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests for {@link Main}.
 */
public class MainTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    /** Retired commands fail and display the remaining supported modes. */
    @Test
    public void retiredUpgradeCommandShowsAvailableModes() throws Exception {
        File java = new File(System.getProperty("java.home"), "bin/java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        File output = tmp.newFile();
        Process process = new ProcessBuilder(java.getPath(), "-cp", classpath, Main.class.getName(), "upgrade")
                .redirectErrorStream(true).redirectOutput(output).start();
        try {
            Assert.assertTrue("CLI timed out", process.waitFor(30, TimeUnit.SECONDS));
            String message = Files.readString(output.toPath());
            Assert.assertEquals(message, 1, process.exitValue());
            String prefix = "Available run modes: ";
            List<String> modes = message.lines()
                    .filter(line -> line.startsWith(prefix))
                    .flatMap(line -> Arrays.stream(line.substring(prefix.length()).split(", ")))
                    .toList();
            Assert.assertFalse(message, modes.contains("upgrade"));
            Assert.assertTrue(message, modes.contains("unlockupgrade"));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }
}
