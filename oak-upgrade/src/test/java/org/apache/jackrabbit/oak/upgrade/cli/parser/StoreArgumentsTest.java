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
package org.apache.jackrabbit.oak.upgrade.cli.parser;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.jackrabbit.oak.commons.junit.LogCustomizer;
import org.apache.jackrabbit.oak.spi.commit.CommitInfo;
import org.apache.jackrabbit.oak.spi.commit.EmptyHook;
import org.apache.jackrabbit.oak.spi.state.NodeBuilder;
import org.apache.jackrabbit.oak.spi.state.NodeStore;
import org.apache.jackrabbit.oak.upgrade.cli.OakUpgrade;
import org.apache.jackrabbit.oak.upgrade.cli.container.NodeStoreContainer;
import org.apache.jackrabbit.oak.upgrade.cli.container.SegmentNodeStoreContainer;
import org.apache.jackrabbit.oak.upgrade.cli.container.SegmentTarNodeStoreContainer;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.event.Level;

public class StoreArgumentsTest {

    private static final List<String> RETIRED_OPTIONS = List.of(
            "--early-shutdown", "--fail-on-error", "--skip-init", "--skip-name-check"
    );

    private static final String RETIRED_OPTIONS_WARNING = "Warning: ignoring retired Jackrabbit Classic options:";

    private static final String OAK_2_8_0_DOWNLOAD = "https://repo.maven.apache.org/maven2/org/apache/jackrabbit/"
            + "oak-upgrade/2.8.0/oak-upgrade-2.8.0.jar";

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testSameRepositoryFails() throws CliArgumentException {
        MigrationCliArguments parsed = new MigrationCliArguments(OptionParserFactory.create().parse("my/repo", "my/repo"));
        MigrationOptions options = new MigrationOptions(parsed);
        CliArgumentException error = Assert.assertThrows(CliArgumentException.class,
                () -> new StoreArguments(options, parsed.getArguments()));
        Assert.assertTrue(error.getMessage().contains("same repository"));
    }

    /** Old commands still copy Oak content and report all ignored flags in one warning. */
    @Test
    public void testRetiredFlagsDoNotPreventSidegrade() throws Exception {
        NodeStoreContainer source = new SegmentTarNodeStoreContainer(tmp.newFolder("oak-source"));
        populateOakSource(source);
        File destination = new File(tmp.getRoot(), "destination");
        List<String> args = new ArrayList<>(RETIRED_OPTIONS);
        args.add("--skip-init");
        args.add(source.getDescription());
        args.add(destination.getPath());

        String output = runCli(0, args.toArray(String[]::new));

        List<String> warnings = output.lines().filter(line -> line.startsWith(RETIRED_OPTIONS_WARNING)).toList();
        Assert.assertEquals(output, List.of(RETIRED_OPTIONS_WARNING + " " + String.join(", ", RETIRED_OPTIONS) + "."), warnings);
        Assert.assertTrue(output, output.contains(OAK_2_8_0_DOWNLOAD));
        assertCopiedTo(destination);
    }

    /** Warnings identify only the retired option actually supplied. */
    @Test
    public void testRetiredFlagsRemainIndependent() throws Exception {
        for (String option : RETIRED_OPTIONS) {
            String output = runCli(0, option, "--help");
            List<String> warnings = output.lines().filter(line -> line.startsWith(RETIRED_OPTIONS_WARNING)).toList();
            Assert.assertEquals(output, List.of(RETIRED_OPTIONS_WARNING + " " + option + "."), warnings);
        }
    }

    /** Programmatic sidegrade also accepts commands that still contain the retired flags. */
    @Test
    public void testSharedParserAcceptsRetiredFlags() throws Exception {
        NodeStoreContainer source = new SegmentTarNodeStoreContainer(tmp.newFolder("oak-source"));
        populateOakSource(source);
        File destination = new File(tmp.getRoot(), "destination");
        List<String> args = new ArrayList<>(RETIRED_OPTIONS);
        args.add(source.getDescription());
        args.add(destination.getPath());

        OakUpgrade.migrate(parse(args.toArray(String[]::new)));

        assertCopiedTo(destination);
    }

    /** A typo in an option is not mistaken for a retired Classic flag. */
    @Test
    public void testUnrelatedOptionKeepsParserError() throws Exception {
        File destination = new File(tmp.getRoot(), "destination");
        String output = runCli(1, "--skip-init", "--not-an-oak-option", "source", destination.getPath());
        Assert.assertTrue(output, output.contains("UnrecognizedOptionException"));
        Assert.assertFalse(output, output.contains(RETIRED_OPTIONS_WARNING));
        Assert.assertFalse(destination.exists());
    }

    /** Only parsed flags, not values or operands after the delimiter, trigger a warning. */
    @Test
    public void testFlagLikeOperandsDoNotTriggerWarning() throws Exception {
        String output = runCli(0, "--help", "--src-user", "--skip-init", "--", "--early-shutdown");
        Assert.assertTrue(output, output.contains("Usage:"));
        Assert.assertFalse(output, output.contains(RETIRED_OPTIONS_WARNING));
    }

    /** Accepting the retired flags does not re-enable Classic migration. */
    @Test
    public void testClassicSourceWithRetiredFlagStillFails() throws Exception {
        File source = tmp.newFolder("classic-source");
        Files.createDirectory(source.toPath().resolve("workspaces"));
        File destination = new File(tmp.getRoot(), "destination");

        String output = runCli(1, "--skip-init", source.getPath(), destination.getPath());

        Assert.assertTrue(output, output.contains("Jackrabbit Classic sources are not supported"));
        Assert.assertFalse(destination.exists());
    }

    @Test
    public void testHelpOnlyAdvertisesSidegrade() throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        try (PrintStream helpOut = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            System.setOut(helpOut);
            OakUpgrade.main("--help");
        } finally {
            System.setOut(originalOut);
        }
        String help = output.toString(StandardCharsets.UTF_8);
        Assert.assertTrue(help.contains("Usage: java -jar oak-upgrade-*.jar [options] source destination"));
        Assert.assertTrue(help.contains("segment-old:"));
        Assert.assertFalse(help.contains("jcr2_source"));
        for (String option : RETIRED_OPTIONS) {
            Assert.assertFalse(help.contains(option));
        }
    }

    @Test
    public void testXmlInputIsRejectedWithoutCreatingDestination() throws Exception {
        File xml = tmp.newFile("custom-config.XML");
        File destination = new File(tmp.getRoot(), "destination");
        assertClassicMigrationRejected(xml.getPath(), destination.getPath());
        Assert.assertFalse(destination.exists());
        assertClassicMigrationRejected(destination.getPath(), xml.getPath());
        Assert.assertFalse(destination.exists());
    }

    @Test
    public void testClassicHomesAreRejectedWithoutCreatingDestination() throws Exception {
        File classicWithConfig = tmp.newFolder("classic-with-config");
        Files.createFile(classicWithConfig.toPath().resolve("repository.xml"));
        Files.createDirectory(classicWithConfig.toPath().resolve("segmentstore"));
        File classicWithWorkspaces = tmp.newFolder("classic-with-workspaces");
        Files.createDirectory(classicWithWorkspaces.toPath().resolve("workspaces"));
        File destination = new File(tmp.getRoot(), "destination");

        assertClassicMigrationRejected(classicWithConfig.getPath(), destination.getPath());
        assertClassicMigrationRejected("segment-old:" + classicWithWorkspaces.getPath(), destination.getPath());
        assertClassicMigrationRejected(classicWithWorkspaces.getPath());
        Assert.assertFalse(destination.exists());
    }

    /** Reject Classic homes in the destination slot before creating an Oak store. */
    @Test
    public void testClassicDestinationsAreRejectedWithoutCreatingSegmentStore() throws Exception {
        NodeStoreContainer source = new SegmentTarNodeStoreContainer(tmp.newFolder("oak-source"));
        populateOakSource(source);
        File classicWithConfig = tmp.newFolder("classic-with-config");
        Files.createFile(classicWithConfig.toPath().resolve("repository.xml"));
        File classicWithWorkspaces = tmp.newFolder("classic-with-workspaces");
        Files.createDirectory(classicWithWorkspaces.toPath().resolve("workspaces"));

        assertClassicDestinationRejected(source.getDescription(), classicWithConfig.getPath());
        assertClassicDestinationRejected("--src-external-ds=false", source.getDescription(),
                StoreArguments.SEGMENT_OLD_PREFIX + classicWithWorkspaces.getPath());
        Assert.assertFalse(new File(classicWithConfig, "segmentstore").exists());
        Assert.assertFalse(new File(classicWithWorkspaces, "segmentstore").exists());
    }

    /** A zero-byte journal must not turn a Classic home into a writable Oak destination. */
    @Test
    public void testClassicDestinationWithEmptyJournalIsNotModified() throws Exception {
        NodeStoreContainer source = new SegmentTarNodeStoreContainer(tmp.newFolder("oak-source"));
        populateOakSource(source);
        File home = tmp.newFolder("classic-destination");
        Files.createDirectory(home.toPath().resolve("workspaces"));
        File segmentStore = tmp.newFolder("classic-destination", "segmentstore");
        File journal = new File(segmentStore, "journal.log");
        Files.createFile(journal.toPath());

        assertClassicDestinationRejected(source.getDescription(), home.getPath());
        assertClassicDestinationRejected(source.getDescription(), StoreArguments.SEGMENT_OLD_PREFIX + home.getPath());
        Assert.assertArrayEquals(new String[]{"journal.log"}, segmentStore.list());
        Assert.assertEquals(0, Files.size(journal.toPath()));
    }

    @Test
    public void testThreeArgumentSyntaxIsRejectedWithoutCreatingDestination() throws Exception {
        File home = tmp.newFolder("classic");
        Files.createDirectory(home.toPath().resolve("workspaces"));
        File xml = tmp.newFile("repository.xml");
        File destination = new File(tmp.getRoot(), "destination");
        assertClassicMigrationRejected(home.getPath(), xml.getPath(), destination.getPath());
        Assert.assertFalse(destination.exists());
    }

    @Test
    public void testMissingAndEmptySegmentSourcesAreNotCreated() {
        File missing = new File(tmp.getRoot(), "missing");
        File destination = new File(tmp.getRoot(), "destination");
        File segmentstore = new File(tmp.getRoot(), "segmentstore");

        assertInvalidSegmentSource(missing.getPath(), destination.getPath());
        assertInvalidSegmentSource(tmp.getRoot().getPath(), destination.getPath());
        Assert.assertFalse(missing.exists());
        Assert.assertFalse(segmentstore.exists());
        Assert.assertFalse(destination.exists());
    }

    @Test
    public void testSidegradeSegmentTarHomeWithClassicArtifacts() throws Exception {
        File home = tmp.newFolder("repository.xml");
        assertSidegradeWithClassicArtifacts(new SegmentTarNodeStoreContainer(home), home);
    }

    @Test
    public void testSidegradeOldSegmentHomeWithClassicArtifacts() throws Exception {
        File home = tmp.newFolder("old-segment-source");
        assertSidegradeWithClassicArtifacts(new SegmentNodeStoreContainer(home), home);
    }

    /** A populated Oak journal does not make a Classic-marked destination writable. */
    @Test
    public void testOakDestinationWithClassicArtifactsIsNotModified() throws Exception {
        File home = tmp.newFolder("oak-destination");
        assertDestinationWithClassicArtifactsRejected(new SegmentTarNodeStoreContainer(home), home);
    }

    /** Old Segment destinations have the same Classic-marker restrictions as Segment Tar. */
    @Test
    public void testOldSegmentDestinationWithClassicArtifactsIsNotModified() throws Exception {
        File home = tmp.newFolder("old-segment-destination");
        assertDestinationWithClassicArtifactsRejected(new SegmentNodeStoreContainer(home), home);
    }

    private void assertDestinationWithClassicArtifactsRejected(NodeStoreContainer target, File home) throws Exception {
        NodeStoreContainer source = new SegmentTarNodeStoreContainer(tmp.newFolder("oak-source"));
        populateOakSource(source);
        try (target) {
            target.open();
        }
        Assert.assertTrue(Files.size(home.toPath().resolve("segmentstore/journal.log")) > 0);
        Files.createFile(home.toPath().resolve("repository.xml"));
        Files.createDirectory(home.toPath().resolve("workspaces"));

        Map<Path, byte[]> before = snapshotFiles(home);
        assertClassicDestinationRejected(source.getDescription(), target.getDescription());
        Map<Path, byte[]> after = snapshotFiles(home);
        Assert.assertEquals(before.keySet(), after.keySet());
        for (Path path : before.keySet()) {
            Assert.assertArrayEquals(path.toString(), before.get(path), after.get(path));
        }
        Assert.assertTrue(Files.isDirectory(home.toPath().resolve("workspaces")));
    }

    private static Map<Path, byte[]> snapshotFiles(File home) throws IOException {
        Map<Path, byte[]> files = new LinkedHashMap<>();
        try (Stream<Path> paths = Files.walk(home.toPath())) {
            for (Path path : paths.filter(Files::isRegularFile).toList()) {
                files.put(home.toPath().relativize(path), Files.readAllBytes(path));
            }
        }
        return files;
    }

    private void assertSidegradeWithClassicArtifacts(NodeStoreContainer source, File home) throws Exception {
        populateOakSource(source);
        Files.createFile(home.toPath().resolve("repository.xml"));
        Files.createDirectory(home.toPath().resolve("workspaces"));

        File destination = new File(tmp.getRoot(), "new-destination");
        assertMixedSourceSidegrades("--src-external-ds=false", source.getDescription(), destination.getPath());
        assertCopiedTo(destination);
    }

    private static void assertMixedSourceSidegrades(String... args) throws Exception {
        LogCustomizer warnings = LogCustomizer.forLogger(StoreArguments.class)
                .filter(Level.WARN).contains("The local source has an Oak journal").create();
        warnings.starting();
        try {
            OakUpgrade.migrate(parse(args));
            Assert.assertEquals(1, warnings.getLogs().size());
            String warning = warnings.getLogs().get(0);
            Assert.assertTrue(warning, warning.contains("Using the Oak segment store only"));
            Assert.assertTrue(warning, warning.contains("interrupted"));
            Assert.assertTrue(warning, warning.contains(OAK_2_8_0_DOWNLOAD));
        } finally {
            warnings.finished();
        }
    }

    private static void assertCopiedTo(File destination) throws Exception {
        try (NodeStoreContainer target = new SegmentTarNodeStoreContainer(destination)) {
            Assert.assertEquals("copied", target.open().getRoot().getChildNode("sidegrade-test").getString("value"));
        }
    }

    private static void populateOakSource(NodeStoreContainer source) throws Exception {
        try (source) {
            NodeStore store = source.open();
            NodeBuilder root = store.getRoot().builder();
            root.child("sidegrade-test").setProperty("value", "copied");
            store.merge(root, EmptyHook.INSTANCE, CommitInfo.EMPTY);
        }
    }

    private static void assertClassicDestinationRejected(String... args) {
        CliArgumentException error = Assert.assertThrows(CliArgumentException.class, () -> OakUpgrade.migrate(parse(args)));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains("Jackrabbit Classic destinations are not supported"));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains("Oak 2.8.0"));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains(OAK_2_8_0_DOWNLOAD));
    }

    private String runCli(int expectedExitCode, String... args) throws Exception {
        File java = new File(System.getProperty("java.home"), "bin/java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        File output = tmp.newFile();
        List<String> command = new ArrayList<>(List.of(java.getPath(), "-cp", classpath, OakUpgrade.class.getName()));
        command.addAll(List.of(args));
        // Process is not AutoCloseable on Java 17.
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true).redirectOutput(output).start();
        try {
            Assert.assertTrue("CLI timed out", process.waitFor(30, TimeUnit.SECONDS));
            String message = Files.readString(output.toPath());
            Assert.assertEquals(message, expectedExitCode, process.exitValue());
            return message;
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    private static void assertClassicMigrationRejected(String... descriptors) {
        String[] args = new String[descriptors.length + 1];
        args[0] = "--src-external-ds=false";
        System.arraycopy(descriptors, 0, args, 1, descriptors.length);
        CliArgumentException error = Assert.assertThrows(CliArgumentException.class, () -> OakUpgrade.migrate(parse(args)));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains("Oak 2.8.0"));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains(OAK_2_8_0_DOWNLOAD));
    }

    private static void assertInvalidSegmentSource(String source, String destination) {
        CliArgumentException error = Assert.assertThrows(CliArgumentException.class,
                () -> OakUpgrade.migrate(parse("--src-external-ds=false", source, destination)));
        Assert.assertTrue(error.getMessage(), error.getMessage().contains("segmentstore"));
    }

    private static MigrationCliArguments parse(String... args) {
        return new MigrationCliArguments(OptionParserFactory.create().parse(args));
    }
}
