/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Rows of XML across a crash: after a power loss at any write or force of a commit, with none or all of the writes in flight applied, each
 * revision has the document that it had, and the next change can be committed.
 */
@Verifies("FMT-260")
@Verifies("FMT-267")
@Isolated
final class XmlRowPowerLossTest {

  private static final String RESOURCE = "resource";
  private static final int REVISIONS = 4;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionSurvivesAPowerLossDuringACommit(final VersioningType versioning) throws IOException {
    try (ForcedForms _ = ForcedForms.rows()) {
      final Path recorded = directory.resolve("recorded");
      final PowerLossRecorder recorder = new PowerLossRecorder();
      final long rowsBefore = ForcedForms.rowPages();
      final List<String> documents = record(recorded, recorder, versioning);
      assertTrue(ForcedForms.rowPages() > rowsBefore, "no page of rows was written");
      final Set<Integer> seen = new HashSet<>();
      final long windowStart = recorder.snapshotMilestones().getLast().lastSeqInclusive();
      final List<PowerLossRecorder.Op> ops = recorder.snapshotOps();
      for (long instant = windowStart + 1; instant <= ops.size(); instant++) {
        for (final boolean applied : new boolean[] {false, true}) {
          final Path crashed = directory.resolve("state-" + instant + applied);
          materialize(recorded, crashed, ops, windowStart, instant, applied);
          seen.add(requireRecovered(crashed, documents, "instant " + instant + ", in flight applied: " + applied));
          Databases.clearGlobalCaches();
          Databases.removeDatabase(crashed);
        }
      }
      assertEquals(Set.of(REVISIONS - 1, REVISIONS), seen, "the crashes reach both sides of the publication");
    }
  }

  /** @return the document of each revision, the one of the recorded commit last */
  private static List<String> record(final Path path, final PowerLossRecorder recorder, final VersioningType versioning) {
    final List<String> documents = new ArrayList<>();
    final XmlHistory history = new XmlHistory(versioning.ordinal(), true);
    PowerLossRecordingStorage.install(path, recorder);
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(versioning)
                                                     .build());
        try (XmlResourceSession session = database.beginResourceSession(RESOURCE); XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(history.document(120)));
          documents.add(text(session, 1));
          for (int revision = 2; revision <= REVISIONS; revision++) {
            if (revision == REVISIONS) {
              recorder.mark("before", REVISIONS - 1);
            }
            changeAndCommit(writer, history);
            documents.add(text(session, revision));
          }
        }
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
    return documents;
  }

  private static void changeAndCommit(final XmlNodeTrx writer, final XmlHistory history) {
    for (int change = 0; change < 12; change++) {
      history.change(writer);
    }
    writer.commit();
  }

  private static void materialize(final Path recorded, final Path crashed, final List<PowerLossRecorder.Op> ops, final long windowStart,
      final long instant, final boolean applied) throws IOException {
    final Set<Long> inFlight = new HashSet<>();
    if (applied) {
      for (final PowerLossRecorder.Op op : ops) {
        if (op.seq > windowStart && op.seq <= instant) {
          inFlight.add(op.seq);
        }
      }
    }
    copy(recorded, crashed);
    Files.write(file(crashed, "sirix.data"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.DATA, instant, inFlight, Map.of()));
    Files.write(file(crashed, "sirix.revisions"),
        CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.REVISIONS, instant, inFlight, Map.of()));
  }

  private static int requireRecovered(final Path path, final List<String> documents, final String where) {
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest == REVISIONS - 1 || newest == REVISIONS, where + ": opened at revision " + newest);
      requireDocuments(session, documents, newest, where);
      try (XmlNodeTrx writer = session.beginNodeTrx()) {
        changeAndCommit(writer, new XmlHistory(77, true));
      }
      Databases.clearGlobalCaches();
      assertTrue(text(session, newest + 1).length() > 0, where);
      requireDocuments(session, documents, newest, where + ", after another commit");
      return newest;
    }
  }

  private static void requireDocuments(final XmlResourceSession session, final List<String> documents, final int newest,
      final String where) {
    for (int revision = 1; revision <= newest; revision++) {
      assertEquals(documents.get(revision - 1), text(session, revision), where + ", revision " + revision);
    }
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
