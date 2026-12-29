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
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-267 across a crash: after a power loss at any write or force of a commit that adds shapes, with
 * none or all of the writes in flight applied, each revision has the shapes it had, and the next commit
 * gives the numbers behind them.
 */
@Verifies("FMT-267")
@Isolated
final class ShapeTableCrashRecoveryTest {

  private static final String RESOURCE = "resource";
  private static final int REVISIONS = 4;
  private static final int SHAPES_PER_COMMIT = 30;

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The shapes here are those of the test. */
  @BeforeEach
  void keepThePagesSlotted() {
    forms = ForcedForms.slotted();
  }

  @AfterEach
  void letTheWriterChoose() {
    forms.close();
  }

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theTableSurvivesAPowerLossDuringACommit(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded");
    final PowerLossRecorder recorder = new PowerLossRecorder();
    PowerLossRecordingStorage.install(recorded, recorder);
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(recorded));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(recorded)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .versioningApproach(versioning)
                                                     .storeDiffs(false)
                                                     .build());
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          for (int revision = 1; revision < REVISIONS; revision++) {
            addAndCommit(writer, revision, revision);
          }
          recorder.mark("before", REVISIONS - 1);
          addAndCommit(writer, REVISIONS, REVISIONS);
        }
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
    final long windowStart = recorder.snapshotMilestones().getLast().lastSeqInclusive();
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
        seen.add(assertRecovers(crashed, "instant " + instant + ", in flight applied: " + applied));
        Databases.clearGlobalCaches();
        Databases.removeDatabase(crashed);
      }
    }
    assertEquals(Set.of(REVISIONS - 1, REVISIONS), seen, "the crashes reach both sides of the publication");
  }

  private static void addAndCommit(final JsonNodeTrx writer, final int revision, final int group) {
    assertTrue(writer.moveTo(1));
    writer.insertObjectRecordAsFirstChild("m" + revision + "-" + group, new StringValue("v"));
    for (int i = 0; i < SHAPES_PER_COMMIT; i++) {
      assertEquals((revision - 1) * SHAPES_PER_COMMIT + i,
          ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(1_000 * group + i)));
    }
    writer.commit();
  }

  private static List<Shape> expected(final int revisions) {
    final List<Shape> shapes = new ArrayList<>();
    for (int revision = 1; revision <= revisions; revision++) {
      for (int i = 0; i < SHAPES_PER_COMMIT; i++) {
        shapes.add(ShapeFixture.named(1_000 * revision + i));
      }
    }
    return shapes;
  }

  private static int assertRecovers(final Path path, final String where) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest == REVISIONS - 1 || newest == REVISIONS, where + ": opened at revision " + newest);
      for (int revision = 1; revision <= newest; revision++) {
        assertEquals(expected(revision), shapes(session, revision), where + ", revision " + revision);
      }
      // Shapes other than those the interrupted commit added take the numbers behind the durable ones.
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        addAndCommit(writer, newest + 1, 77);
      }
      final List<Shape> next = shapes(session, newest + 1);
      assertEquals(expected(newest), next.subList(0, newest * SHAPES_PER_COMMIT), where);
      assertEquals(ShapeFixture.named(77_000), next.get(newest * SHAPES_PER_COMMIT), where);
      for (int revision = 1; revision <= newest; revision++) {
        assertEquals(expected(revision), shapes(session, revision), where + ", again revision " + revision);
      }
      return newest;
    }
  }

  private static List<Shape> shapes(final JsonResourceSession session, final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      return ShapeFixture.shapes(reader.shapes());
    }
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
