/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.backup;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.DurableFiles;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A backup that starts before the maintenance of a companion has looked at it for the first time since
 * the database was opened. What the backup pins of the companion has to stay.
 */
@Verifies("TXN-613")
@Verifies("TXN-614")
final class BackupBeforeFirstMaintenanceTest {

  @TempDir
  private Path directory;

  private Path path;

  @BeforeEach
  void createTwoResourcesWithCompanions() {
    path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      for (final String name : new String[] {"first", "second"}) {
        assertTrue(database.createResource(ResourceConfiguration.newBuilder(name)
                                                                .storageType(StorageType.FILE_CHANNEL)
                                                                .validTimePaths("lo", "hi")
                                                                .build()));
        try (JsonResourceSession session = database.beginResourceSession(name)) {
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(
                "[{\"lo\":\"2010-01-01T00:00:00Z\",\"hi\":\"2020-01-01T00:00:00Z\"}]"));
          }
          drain(companion(session));
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  @Test
  void theFirstPassOfTheMaintenanceRemovesNothingThatABackupCopies() {
    final Path backup = directory.resolve("backup");
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession first = database.beginResourceSession("first")) {
      // One thread maintains all companions of a database: it stands still before it sees the second.
      companion(first).pause();
      try (JsonResourceSession second = database.beginResourceSession("second")) {
        final DerivedIndexMaintainer.Resource unseen = companion(second);
        final AtomicBoolean passed = new AtomicBoolean();
        try (var _ = DurableFiles.observeBarriers(new DurableFiles.BarrierObserver() {
          @Override
          public void afterBarrier(final Path synced) {
            // Only the contents matter here.
          }

          @Override
          public void afterForce(final Path file) {
            if (file.startsWith(backup) && passed.compareAndSet(false, true)) {
              drain(unseen);
            }
          }
        })) {
          BackupManager.backupDatabase(path, backup);
        }
        assertTrue(passed.get());
      }
    }
    restores(backup);
  }

  /** What has to go is still read: the backup does not start, as with any history that has to go back. */
  @Test
  void aCompanionWhoseHistoryCannotGoBackYetIsNotCopied() {
    final Path backup = directory.resolve("backup");
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession first = database.beginResourceSession("first")) {
      companion(first).pause();
      try (JsonResourceSession second = database.beginResourceSession("second")) {
        try (StorageEngineReader _ = companion(second).openSummaryReader()) {
          final SirixIOException refused =
              assertThrows(SirixIOException.class, () -> BackupManager.backupDatabase(path, backup));
          assertTrue(refused.getMessage().contains("has a pending history rewind"), refused.getMessage());
          assertFalse(Files.exists(backup));
        }
        drain(companion(second));
        BackupManager.backupDatabase(path, backup);
      }
    }
    restores(backup);
  }

  /** The source went back and the maintenance has not followed yet: the backup does not start. */
  @Test
  void aCompanionThatHasToFollowItsSourceBackIsNotCopied() {
    final Path backup = directory.resolve("backup");
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession second = database.beginResourceSession("second")) {
      final DerivedIndexMaintainer.Resource maintained = companion(second);
      try (JsonNodeTrx writer = second.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsFirstChild(1);
        writer.commit();
        drain(maintained);
        writer.truncateTo(1);
      }
      final SirixIOException refused =
          assertThrows(SirixIOException.class, () -> BackupManager.backupDatabase(path, backup));
      assertTrue(refused.getMessage().contains("has a pending history rewind"), refused.getMessage());
      assertFalse(Files.exists(backup));
      drain(maintained);
      BackupManager.backupDatabase(path, backup);
    }
    restores(backup);
  }

  private void restores(final Path backup) {
    final Path restored = directory.resolve("restored");
    BackupManager.restoreDatabase(backup, restored);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(restored);
        JsonResourceSession second = database.beginResourceSession("second")) {
      assertEquals(1, second.getMostRecentRevisionNumber());
      drain(companion(second));
      assertEquals(1, companion(second).maintainedRevision());
    }
  }

  private static DerivedIndexMaintainer.Resource companion(final JsonResourceSession session) {
    final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) session;
    shared.enableDerivedIndexes();
    final DerivedIndexMaintainer.Resource maintained = shared.getDerivedResource();
    assertNotNull(maintained);
    return maintained;
  }

  private static void drain(final DerivedIndexMaintainer.Resource maintained) {
    maintained.pause();
    maintained.drain();
    assertNull(maintained.failure());
  }
}
