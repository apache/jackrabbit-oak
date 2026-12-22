/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.jackrabbit.oak.segment.tool;

import static java.util.Objects.requireNonNull;
import static org.apache.jackrabbit.oak.segment.tool.Utils.openReadOnlyFileStore;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.text.DateFormat;
import java.text.MessageFormat;
import java.util.Date;

import org.apache.jackrabbit.oak.segment.RecordId;
import org.apache.jackrabbit.oak.segment.SegmentNotFoundException;
import org.apache.jackrabbit.oak.segment.file.GCJournal;
import org.apache.jackrabbit.oak.segment.file.GCJournal.GCJournalEntry;
import org.apache.jackrabbit.oak.segment.file.JournalEntry;
import org.apache.jackrabbit.oak.segment.file.JournalReader;
import org.apache.jackrabbit.oak.segment.file.ReadOnlyFileStore;
import org.apache.jackrabbit.oak.segment.file.tar.TarPersistence;
import org.apache.jackrabbit.oak.segment.spi.persistence.GCGeneration;
import org.apache.jackrabbit.oak.segment.spi.persistence.GCJournalFile;

/**
 * Read-only sanity check for {@code gc.log}. Verifies that its latest entry is
 * well-formed, points at a readable root, and matches the latest revision in
 * {@code journal.log}, so that garbage collection relies on a valid and
 * up-to-date GC journal.
 * <p>
 * Only local segment stores are supported. The revision is compared by generation
 * numbers only, so a partially compacted revision, which keeps the generation of
 * the last complete compaction, is not reported.
 * <p>
 * The content of the repository is not verified, use {@code oak-run check} for that.
 */
public class GcJournalCheck {

    static final int CONSISTENT = 0;
    static final int INCONSISTENT = 1;

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {

        private File path;

        private PrintWriter out = new PrintWriter(System.out, true);

        private PrintWriter err = new PrintWriter(System.err, true);

        private Builder() {
            // Prevent external instantiation.
        }

        public Builder withPath(File path) {
            this.path = requireNonNull(path, "path");
            return this;
        }

        public Builder withOutWriter(PrintWriter out) {
            this.out = requireNonNull(out, "out");
            return this;
        }

        public Builder withErrWriter(PrintWriter err) {
            this.err = requireNonNull(err, "err");
            return this;
        }

        public GcJournalCheck build() {
            requireNonNull(path, "path");
            return new GcJournalCheck(this);
        }

    }

    private final File path;

    private final PrintWriter out;

    private final PrintWriter err;

    private GcJournalCheck(Builder builder) {
        this.path = builder.path;
        this.out = builder.out;
        this.err = builder.err;
    }

    public int run() {
        print("Checking gc.log at {0}", path);

        try (ReadOnlyFileStore store = openReadOnlyFileStore(path)) {
            // 1. The latest journal.log revision is the reference, so it must be accessible.
            print("\nChecking journal.log");
            JournalEntry revision = latestRevision();
            GCGeneration head;
            try {
                head = RecordId.fromString(store.getSegmentIdProvider(), revision.getRevision())
                    .getSegmentId().getGcGeneration();
            } catch (IllegalArgumentException e) {
                printError("Latest journal.log revision {0} is not accessible: invalid record id",
                    revision.getRevision());
                return INCONSISTENT;
            } catch (SegmentNotFoundException e) {
                printError("Latest journal.log revision {0} is not accessible: missing segment {1}",
                    revision.getRevision(), e.getSegmentId());
                return INCONSISTENT;
            }
            print("Latest revision is {0} from {1}", revision.getRevision(), timestampToString(revision.getTimestamp()));
            print("Latest revision is at generation {0}, full generation {1}",
                head.getGeneration(), head.getFullGeneration());

            print("\nChecking gc.log");
            GCJournalFile gcJournalFile = new TarPersistence(path).getGCJournalFile();
            boolean empty;
            try {
                // GCJournal swallows read errors, which would make an unreadable gc.log look empty.
                empty = gcJournalFile.readLines().isEmpty();
            } catch (IOException e) {
                printError("gc.log is not readable: {0}", e.getMessage());
                return INCONSISTENT;
            }

            if (empty) {
                // Any generation above zero was produced by a compaction, which should have been journaled.
                if (head.getGeneration() == 0 && head.getFullGeneration() == 0) {
                    print("No entries found and the store was never compacted, nothing to check");
                    return CONSISTENT;
                }
                printError("gc.log has no entries but the latest revision is at generation {0}, full generation {1}",
                    head.getGeneration(), head.getFullGeneration());
                return INCONSISTENT;
            }

            GCJournalEntry latest = new GCJournal(gcJournalFile).read();
            GCGeneration journal = latest.getGcGeneration();
            print("Latest entry is at generation {0}, full generation {1}, root {2} from {3}",
                journal.getGeneration(), journal.getFullGeneration(), latest.getRoot(), timestampToString(latest.getTs()));

            // 2. The latest entry must be parseable.
            if (journal.getGeneration() < 0 || journal.getFullGeneration() < 0) {
                printError("Latest gc.log entry is malformed");
                return INCONSISTENT;
            }

            // 3. The recorded root must still be readable.
            String unreadable = rootReadError(store, latest.getRoot());
            if (unreadable != null) {
                printError("gc.log root {0} is not accessible: {1}", latest.getRoot(), unreadable);
                return INCONSISTENT;
            }
            print("Root is accessible");

            // 4. The latest entry must match the latest revision, else it is stale.
            if (journal.getGeneration() != head.getGeneration()
                || journal.getFullGeneration() != head.getFullGeneration()) {
                printError("gc.log is stale: latest entry does not match the latest journal.log revision");
                return INCONSISTENT;
            }

            print("\nOverall");
            print("gc.log is consistent with the latest journal.log revision");
            return CONSISTENT;
        } catch (Exception e) {
            printError("Unable to check gc.log: {0}", e.getMessage());
            e.printStackTrace(err);
            return INCONSISTENT;
        }
    }

    private JournalEntry latestRevision() throws IOException {
        try (JournalReader reader = new JournalReader(new TarPersistence(path).getJournalFile())) {
            // The store only opens if journal.log has an accessible revision, so there is at least one entry.
            return reader.next();
        }
    }

    private static String timestampToString(long timestamp) {
        return timestamp < 0 ? "unknown time" : DateFormat.getDateTimeInstance().format(new Date(timestamp));
    }

    private static String rootReadError(ReadOnlyFileStore store, String root) {
        try {
            RecordId rootId = RecordId.fromString(store.getSegmentIdProvider(), root);
            // Force a read of the root node to surface a missing segment.
            store.getReader().readNode(rootId).getPropertyCount();
            return null;
        } catch (IllegalArgumentException e) {
            return "invalid record id";
        } catch (SegmentNotFoundException e) {
            return "missing segment " + e.getSegmentId();
        }
    }

    private void print(String format, Object... arguments) {
        out.println(MessageFormat.format(format, arguments));
    }

    private void printError(String format, Object... arguments) {
        err.println(MessageFormat.format(format, arguments));
    }

}
