/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.backup;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.DurableFiles;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-614 clause 7: a power loss may leave a file that was made with none of its contents, as long as they
 * were not forced. So nothing that makes a target a database may be there before its contents are durable.
 */
@Verifies("TXN-614")
final class UnfinishedRestoreTest {

  @TempDir
  private Path directory;

  private Path source;

  @BeforeEach
  void createDatabase() {
    source = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(source));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(source)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
      try (JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild().commit();
      }
    }
  }

  @Test
  void aBackupIsNoDatabaseUntilItsSettingsAreDurable() {
    final Path backup = directory.resolve("backup");
    noDatabaseWhileContentsAreForced(backup, () -> BackupManager.backupDatabase(source, backup));
  }

  @Test
  void aRestoredDatabaseIsNoneUntilItsSettingsAreDurable() {
    final Path backup = directory.resolve("backup");
    BackupManager.backupDatabase(source, backup);
    final Path restored = directory.resolve("restored");
    noDatabaseWhileContentsAreForced(restored, () -> BackupManager.restoreDatabase(backup, restored));
    assertEquals(DatabaseConfiguration.deserialize(source).getMaxResourceID(),
        DatabaseConfiguration.deserialize(restored).getMaxResourceID());
  }

  private static void noDatabaseWhileContentsAreForced(final Path target, final Runnable copy) {
    final List<Path> tooEarly = new ArrayList<>();
    final List<Path> forced = new ArrayList<>();
    try (var _ = DurableFiles.observeBarriers(new DurableFiles.BarrierObserver() {
      @Override
      public void afterBarrier(final Path synced) {
        // The names become durable after the contents.
      }

      @Override
      public void afterForce(final Path file) {
        if (file.startsWith(target)) {
          forced.add(file);
          // What opening the finished target writes goes through a file of another name as well.
          if (Databases.existsDatabase(target) && !file.toString().endsWith(".tmp")) {
            tooEarly.add(file);
          }
        }
      }
    })) {
      assertFalse(Databases.existsDatabase(target));
      copy.run();
    }
    assertFalse(forced.isEmpty());
    assertEquals(List.of(), tooEarly, "files whose contents were not durable when the target passed for a database");
    assertTrue(Databases.existsDatabase(target));
    assertTrue(Files.isDirectory(target.resolve("resources").resolve("r")));
  }
}
