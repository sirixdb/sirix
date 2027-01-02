/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.page.XmlHistory;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Rows of XML across a crash: after a power loss at any write or force of a commit, with none, all or some of the writes in flight applied and
 * some of them in part, each revision has the nodes that it had, and the next change can be committed.
 */
@Verifies("FMT-260")
@Verifies("FMT-267")
@Isolated
final class XmlRowPowerLossTest {

  private static final String RESOURCE = "resource";
  private static final int REVISIONS = 4;
  private static final int SEEDS = Integer.getInteger("sirix.xmlrows.crashSeeds", 2);
  private static final int FIRST_SEED = Integer.getInteger("sirix.xmlrows.firstCrashSeed", 0);

  /** What became of the writes that no force had completed. */
  private enum InFlight {
    NONE, ALL, SOME
  }

  /** The choices of a history: over 16 seeds each form meets labels and hashes in every combination. */
  private record Settings(FragmentForms form, boolean labels, boolean hashes, int window) {

    private static final List<FragmentForms> FORMS =
        List.of(FragmentForms.ROWS, FragmentForms.BY_TURNS, FragmentForms.ROWS_ON_SLOTS, FragmentForms.SLOTS_ON_ROWS);

    static Settings of(final int seed) {
      final int form = seed % FORMS.size();
      final int round = seed / FORMS.size();
      return new Settings(FORMS.get(form), (round + form) % 2 == 1, (round / 2 + (form + 1) / 2) % 2 == 1, 1 + (seed + round + 2) % 4);
    }
  }

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionSurvivesAPowerLossDuringACommit(final VersioningType versioning) throws IOException {
    for (int seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++) {
      final Settings settings = Settings.of(seed);
      try (ForcedForms _ = settings.form.force()) {
        requireEveryRevisionAfterAPowerLoss(versioning, settings, seed, "seed " + seed + ", " + versioning + ", " + settings);
      }
    }
  }

  private void requireEveryRevisionAfterAPowerLoss(final VersioningType versioning, final Settings settings, final int seed,
      final String history) throws IOException {
    final Path recorded = directory.resolve("recorded" + seed);
    final PowerLossRecorder recorder = new PowerLossRecorder();
    final long rowsBefore = ForcedForms.rowPages();
    final List<List<String>> revisions = record(recorded, recorder, versioning, settings, seed);
    assertTrue(ForcedForms.rowPages() > rowsBefore, history + ": no page of rows was written");
    final Set<Integer> seen = new HashSet<>();
    final long windowStart = recorder.snapshotMilestones().getLast().lastSeqInclusive();
    final List<PowerLossRecorder.Op> ops = recorder.snapshotOps();
    for (long instant = windowStart + 1; instant <= ops.size(); instant++) {
      for (final InFlight applied : InFlight.values()) {
        final Path crashed = directory.resolve("state-" + instant + applied);
        materialize(recorded, crashed, ops, windowStart, instant, applied, new Random(31L * seed + instant));
        seen.add(requireRecovered(crashed, revisions, seed, history + ", instant " + instant + ", in flight applied: " + applied));
        Databases.clearGlobalCaches();
        Databases.removeDatabase(crashed);
      }
    }
    assertEquals(Set.of(REVISIONS - 1, REVISIONS), seen, history + ": the crashes reach both sides of the publication");
    Databases.removeDatabase(recorded);
  }

  /** @return the document and the nodes of each revision, that of the recorded commit last */
  private static List<List<String>> record(final Path path, final PowerLossRecorder recorder, final VersioningType versioning,
      final Settings settings, final int seed) {
    final List<List<String>> revisions = new ArrayList<>();
    final XmlHistory history = new XmlHistory(versioning.ordinal() + 4L * seed, true);
    PowerLossRecordingStorage.install(path, recorder);
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(versioning)
                                                     .maxNumberOfRevisionsToRestore(settings.window)
                                                     .useDeweyIDs(settings.labels)
                                                     .hashType(settings.hashes
                                                         ? HashType.ROLLING
                                                         : HashType.NONE)
                                                     .build());
        try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(history.document(120)));
          revisions.add(contents(session, 1));
          for (int revision = 2; revision <= REVISIONS; revision++) {
            if (revision == REVISIONS) {
              recorder.mark("before", REVISIONS - 1);
            }
            changeAndCommit(writer, history);
            revisions.add(contents(session, revision));
          }
        }
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
    return revisions;
  }

  private static void changeAndCommit(final XmlNodeTrx writer, final XmlHistory history) {
    for (int change = 0; change < 12; change++) {
      history.change(writer);
    }
    writer.commit();
  }

  private static void materialize(final Path recorded, final Path crashed, final List<PowerLossRecorder.Op> ops, final long windowStart,
      final long instant, final InFlight applied, final Random random) throws IOException {
    final Set<Long> inFlight = new HashSet<>();
    final Map<Long, Integer> inPart = new HashMap<>();
    for (final PowerLossRecorder.Op op : ops) {
      if (applied == InFlight.NONE || op.seq <= windowStart || op.seq > instant) {
        continue;
      }
      final int fate = applied == InFlight.ALL
          ? 0
          : random.nextInt(3);
      if (fate == 0) {
        inFlight.add(op.seq);
      } else if (fate == 1 && op.kind == PowerLossRecorder.OpKind.WRITE) {
        inPart.put(op.seq, random.nextInt(op.bytes.length));
      }
    }
    copy(recorded, crashed);
    Files.write(file(crashed, "sirix.data"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.DATA, instant, inFlight, inPart));
    Files.write(file(crashed, "sirix.revisions"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.REVISIONS, instant, inFlight, inPart));
  }

  private static int requireRecovered(final Path path, final List<List<String>> revisions, final int seed, final String where) {
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest == REVISIONS - 1 || newest == REVISIONS, where + ": opened at revision " + newest);
      requireContents(session, revisions, newest, where);
      final List<String> next;
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        changeAndCommit(writer, new XmlHistory(77L + seed, true));
        next = contents(session, newest + 1);
      }
      Databases.clearGlobalCaches();
      assertEquals(next, contents(session, newest + 1), where + ", the next commit");
      requireContents(session, revisions, newest, where + ", after another commit");
      return newest;
    }
  }

  private static void requireContents(final XmlResourceSession session, final List<List<String>> revisions, final int newest,
      final String where) {
    for (int revision = 1; revision <= newest; revision++) {
      final List<String> expected = revisions.get(revision - 1);
      final List<String> found = contents(session, revision);
      for (int line = 0; line < Math.min(expected.size(), found.size()); line++) {
        assertEquals(expected.get(line), found.get(line), where + ", revision " + revision);
      }
      assertEquals(expected.size(), found.size(), where + ", revision " + revision);
    }
  }

  /** The document, and behind it what a cursor says of each node. */
  private static List<String> contents(final XmlResourceSession session, final int revision) {
    final List<String> contents = new ArrayList<>();
    contents.add(text(session, revision));
    try (XmlNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
      for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
        contents.add(cursor.moveTo(key)
            ? XmlHistory.describe(cursor, key)
            : "no node " + key);
      }
    }
    return contents;
  }

  private static String text(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static Path file(final Path database, final String name) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                   .resolve(RESOURCE)
                   .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                   .resolve(name);
  }

  private static void copy(final Path source, final Path target) throws IOException {
    try (Stream<Path> paths = Files.walk(source)) {
      for (final Path path : (Iterable<Path>) paths::iterator) {
        final Path copied = target.resolve(source.relativize(path));
        if (Files.isDirectory(path)) {
          Files.createDirectories(copied);
        } else {
          Files.copy(path, copied);
        }
      }
    }
  }
}
