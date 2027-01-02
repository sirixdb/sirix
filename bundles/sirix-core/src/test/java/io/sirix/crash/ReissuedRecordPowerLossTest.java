/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.index.hot.ExhaustiveStructuralChecks;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.junit.jupiter.api.extension.ExtendWith;

import static io.sirix.crash.PowerLossRecorder.TargetFile.DATA;
import static io.sirix.crash.PowerLossRecorder.TargetFile.REVISIONS;
import static io.sirix.crash.PowerLossSimulationTest.RESOURCE;
import static io.sirix.crash.PowerLossSimulationTest.dataFilePath;
import static io.sirix.crash.PowerLossSimulationTest.revisionsFilePath;
import static io.sirix.crash.PowerLossSimulationTest.serializeRevision;
import static io.sirix.crash.PowerLossSimulationTest.writeStateDir;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The records of the revisions file are forced only when the beacons cannot repeat them any more. A
 * truncation frees the numbers of records that were forced before; the records written under these
 * numbers afterwards have to be forced again (TXN-404, TXN-604).
 */
@Verifies("TXN-404")
@Verifies("TXN-604")
@ExtendWith(ExhaustiveStructuralChecks.class)
final class ReissuedRecordPowerLossTest {

  private static final int TARGET = 2;

  /** The beacons repeat 16 records: this many commits after the target push some of them out. */
  private static final int NEWEST = TARGET + IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY + 3;

  @Test
  void reissuedRecordsOutliveAPowerFailure(@TempDir final Path root) throws IOException {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var database = Databases.openJsonDatabase(store)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).storeDiffs(false).build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.commit();
      }
    }

    final List<String> contents = new ArrayList<>();
    final List<Op> recorded = record(store, session -> {
      commitUpTo(session, 1_000);
      try (final var writer = session.beginNodeTrx()) {
        writer.truncateTo(TARGET);
      }
      commitUpTo(session, 2_000);
      contents.addAll(contents(session));
    });

    // The device kept what was forced and nothing else.
    final long end = recorded.getLast().seq;
    final Path afterPowerLoss = root.resolve("after-power-loss");
    writeStateDir(store, afterPowerLoss, CrashStateMaterializer.materialize(recorded, DATA, end, Set.of(), Map.of()),
        CrashStateMaterializer.materialize(recorded, REVISIONS, end, Set.of(), Map.of()), false);
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(afterPowerLoss);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(contents, contents(session));
    }
  }

  private static void commitUpTo(final JsonResourceSession session, final int firstValue) {
    for (int revision = session.getMostRecentRevisionNumber() + 1; revision <= NEWEST; revision++) {
      try (final var writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsFirstChild(firstValue + revision);
        writer.commit();
      }
    }
  }

  private static List<String> contents(final JsonResourceSession session) {
    assertEquals(NEWEST, session.getMostRecentRevisionNumber());
    final List<String> contents = new ArrayList<>(NEWEST);
    for (int revision = 1; revision <= NEWEST; revision++) {
      contents.add(serializeRevision(session, revision));
    }
    return contents;
  }

  /**
   * Runs the work in one process; the operations start with the bytes that both files held before.
   */
  private static List<Op> record(final Path store, final Consumer<JsonResourceSession> work) throws IOException {
    Databases.clearGlobalCaches();
    final PowerLossRecorder recorder = new PowerLossRecorder();
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(store)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(store)), WriteDurability.SYNC);
    PowerLossRecordingStorage.install(store, recorder);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      work.accept(session);
      return recorder.snapshotOps();
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
  }
}
