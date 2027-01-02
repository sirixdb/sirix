/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-241 across a crash: after a power loss at any write or force of a commit, with none or all of
 * the writes in flight applied, every revision the reopened resource shows has the node history it
 * had before, and the next commit continues it.
 */
@Verifies("FMT-241")
@Isolated
final class NodeHistoryCrashRecoveryTest {

  private static final String RESOURCE = "resource";

  private static final int MEMBERS = 1_200;

  private static final int REVISIONS = 4;

  @TempDir
  Path directory;

  /**
   * The stores name their files by the real path, and the recording storage compares with it. On
   * macOS the temporary directory lies behind a link.
   */
  @BeforeEach
  void realDirectory() throws IOException {
    directory = directory.toRealPath();
  }

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void historiesSurviveAPowerLossDuringACommit(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded");
    final PowerLossRecorder recorder = new PowerLossRecorder();
    final List<int[][]> histories = new ArrayList<>();
    histories.add(new int[0][]);
    final long windowStart;
    PowerLossRecordingStorage.install(recorded, recorder);
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(recorded));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(recorded)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(versioning)
                                                     .storeNodeHistory(true)
                                                     .storeDiffs(false)
                                                     .build());
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          for (int member = 0; member < MEMBERS; member++) {
            assertTrue(writer.moveTo(1));
            writer.insertObjectRecordAsFirstChild("m" + member, new StringValue("0"));
          }
          writer.commit();
          for (int revision = 2; revision < REVISIONS; revision++) {
            touch(writer, revision);
          }
          recorder.mark("before", REVISIONS - 1);
          touch(writer, REVISIONS);
          for (int revision = 1; revision <= REVISIONS; revision++) {
            histories.add(histories(session, revision));
          }
        }
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
    assertArrayEquals(new int[] {1, 2, 3, 4}, histories.get(REVISIONS)[10], "fixture: a member of every commit");
    windowStart = recorder.snapshotMilestones().getLast().lastSeqInclusive();

    final List<PowerLossRecorder.Op> ops = recorder.snapshotOps();
    final Set<Integer> seen = new HashSet<>();
    int state = 0;
    for (long instant = windowStart + 1; instant <= ops.size(); instant++) {
      for (final boolean applied : new boolean[] {false, true}) {
        final Set<Long> inFlight = new HashSet<>();
        if (applied) {
          for (final PowerLossRecorder.Op op : ops) {
            if (op.seq > windowStart && op.seq <= instant) {
              inFlight.add(op.seq);
            }
          }
        }
        final Path crashed = directory.resolve("state-" + state++);
        copy(recorded, crashed);
        Files.write(file(crashed, "sirix.data"),
            CrashStateMaterializer.materialize(ops, PowerLossRecorder.TargetFile.DATA, instant, inFlight, Map.of()));
        Files.write(file(crashed, "sirix.revisions"), CrashStateMaterializer.materialize(ops,
            PowerLossRecorder.TargetFile.REVISIONS, instant, inFlight, Map.of()));
        seen.add(assertRecovers(crashed, histories, "instant " + instant + ", in flight applied: " + applied));
        Databases.clearGlobalCaches();
        Databases.removeDatabase(crashed);
      }
    }
    assertEquals(Set.of(REVISIONS - 1, REVISIONS), seen, "the crashes reach both sides of the publication");
  }

  private static void touch(final JsonNodeTrx writer, final int revision) {
    for (int key = 10; key < 60; key++) {
      assertTrue(writer.moveTo(key));
      writer.setStringValue("r" + revision);
    }
    assertTrue(writer.moveTo(1_000 + 20 * revision));
    writer.setStringValue("r" + revision);
    writer.commit();
  }

  /** Every revision reads as before; one more commit appends to what is there. */
  private static int assertRecovers(final Path path, final List<int[][]> histories, final String where) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest == REVISIONS - 1 || newest == REVISIONS, where + ": opened at revision " + newest);
      for (int revision = 1; revision <= newest; revision++) {
        assertArrayEquals(histories.get(revision), histories(session, revision), where + ", revision " + revision);
      }
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        touch(writer, newest + 1);
      }
      final int[][] continued = histories(session, newest + 1);
      final int[] before = histories.get(newest)[10];
      assertEquals(before.length + 1, continued[10].length, where);
      assertEquals(newest + 1, continued[10][before.length], where);
      assertArrayEquals(histories.get(newest)[900], continued[900], where);
      return newest;
    }
  }

  private static int[][] histories(final JsonResourceSession session, final int revision) {
    final int[][] histories = new int[MEMBERS + 2][];
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      for (int key = 1; key < histories.length; key++) {
        histories[key] =
            ((RevisionReferencesNode) reader.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0)).getRevisions();
      }
    }
    return histories;
  }

  private static Path file(final Path database, final String name) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                   .resolve(RESOURCE)
                   .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                   .resolve(name);
  }

  private static void copy(final Path source, final Path target) throws IOException {
    try (final Stream<Path> paths = Files.walk(source)) {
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
