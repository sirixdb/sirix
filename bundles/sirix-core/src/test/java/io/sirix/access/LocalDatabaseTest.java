/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.DurableFiles;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.commitNextValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.createResource;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * What an unknown commit outcome refuses ends with the resource it is about or with the open
 * database instance ({@code spec: TXN-705} clauses 3 and 5). However the resource was removed, a
 * new one under its name is another resource and takes writes.
 */
@Isolated
@Verifies("TXN-705")
final class LocalDatabaseTest {

  private static final String RESOURCE = "orders";

  @TempDir
  private Path directory;

  private Path databasePath;

  private ForceFaults faults;

  @BeforeEach
  void setUp() throws IOException {
    databasePath = directory.toRealPath().resolve("db");
    createDatabase(Model.JSON, databasePath);
    faults = ForceFaults.install(databasePath);
  }

  @AfterEach
  void tearDown() {
    faults.close();
  }

  @Test
  void aResourceCreatedAfterTheRemovalOfAnUncertainOneTakesWrites() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createUncertainResource(database);

      database.removeResource(RESOURCE);

      assertANewResourceTakesWrites(database);
    }
  }

  /** Somebody else deleted the directory; the removal has only the state in this process left. */
  @Test
  void aRemovalAfterTheDirectoryIsGoneEndsTheUncertaintyToo() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createUncertainResource(database);
      SirixFiles.recursiveRemove(resourceDirectory());
      assertFalse(Files.exists(resourceDirectory()));

      database.removeResource(RESOURCE);

      assertANewResourceTakesWrites(database);
    }
  }

  /**
   * The rename of a removal took effect and then its directory barrier failed. The caller gets the
   * failure, but the uncertain files no longer lie under the name of the resource.
   */
  @Test
  void aRemovalThatFailsBehindItsRenameLeavesTheNameFree() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createUncertainResource(database);
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(eq(resourceDirectory()), any(Path.class))).thenAnswer(rename -> {
          rename.callRealMethod();
          throw new IOException("injected directory barrier failure");
        });
        assertThrows(SirixIOException.class, () -> database.removeResource(RESOURCE));
      }
      assertFalse(Files.exists(resourceDirectory()));

      assertANewResourceTakesWrites(database);
    }
  }

  /** The rename itself failed: the uncertain files are still there and still take no write. */
  @Test
  void aRemovalThatFailsBeforeItsRenameKeepsTheRefusal() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createUncertainResource(database);
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(eq(resourceDirectory()), any(Path.class)))
             .thenThrow(new IOException("injected rename failure"));
        assertThrows(SirixIOException.class, () -> database.removeResource(RESOURCE));
      }

      try (ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
        assertTrue(assertThrows(CommitOutcomeUnknownException.class, session::beginNodeTrx).isRefusal());
      }
    }
  }

  @Test
  void theNextOpenOfTheDatabaseTakesWritesAgain() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createUncertainResource(database);
    }
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      commitNextValue(session, Model.JSON, 2, "after the reopen");
      assertEquals(head + 1, session.getMostRecentRevisionNumber());
    }
  }

  private void createUncertainResource(final Database<? extends ResourceSession<?, ?>> database) {
    createResource(database, RESOURCE, StorageType.FILE_CHANNEL);
    try (ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      commitFirstValue(session, Model.JSON, "first");
      faults.arm(1, Loss.KEPT);
      assertThrows(CommitOutcomeUnknownException.class, () -> commitNextValue(session, Model.JSON, 2, "uncertain"));
    }
  }

  private static void assertANewResourceTakesWrites(final Database<? extends ResourceSession<?, ?>> database) {
    createResource(database, RESOURCE, StorageType.FILE_CHANNEL);
    try (ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
      commitFirstValue(session, Model.JSON, "new");
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  private Path resourceDirectory() {
    return databasePath.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()).resolve(RESOURCE);
  }
}
