package io.sirix.diff.service;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/** TXN-705 clause 5: only removal settles an uncertain staged commit; retain failure details. */
@Isolated
@Verifies("TXN-705")
final class StagedDatabaseTest {
  @TempDir
  Path directory;

  @Test
  void removalFreesTheStagedNameAndPreservesTheOriginalReportAsDetail() {
    final Path staged = directory.resolve("staged");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(staged)));
    final IOException cause = new IOException("force failed");
    final RuntimeException failure = new RuntimeException(unknown(cause));

    final RuntimeException settled = StagedDatabase.settle(staged, failure);

    assertInstanceOf(SirixIOException.class, settled);
    assertNull(CommitOutcomeUnknownException.findIn(settled));
    assertSame(cause, settled.getCause());
    assertArrayEquals(new Throwable[] {failure}, settled.getSuppressed());
    assertFalse(Files.exists(staged));
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(staged)));
    Databases.removeDatabase(staged);
  }

  @Test
  void failedRemovalKeepsTheUnknownOutcomeAndReportsTheRemovalFailure() {
    final Path staged = directory.resolve("staged");
    assertTrue(Databases.createXmlDatabase(new DatabaseConfiguration(staged)));
    final RuntimeException failure = new RuntimeException(unknown(new IOException("force failed")));
    final IllegalStateException denied = new IllegalStateException("removal denied");
    try (MockedStatic<Databases> boundary = mockStatic(Databases.class)) {
      boundary.when(() -> Databases.removeDatabase(staged)).thenThrow(denied);
      assertSame(failure, StagedDatabase.settle(staged, failure));
    }
    assertArrayEquals(new Throwable[] {denied}, failure.getSuppressed());
    assertTrue(Databases.existsDatabase(staged));
    Databases.removeDatabase(staged);
  }

  @Test
  void anOrdinaryFailureIsPreservedWithoutRemovingTheStage() {
    final Path staged = directory.resolve("staged");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(staged)));
    final IllegalArgumentException failure = new IllegalArgumentException("bad input");
    assertSame(failure, StagedDatabase.settle(staged, failure));
    assertTrue(Databases.existsDatabase(staged));
    Databases.removeDatabase(staged);
  }

  /** Whoever hands over an open database never gets it back, also if its resource is missing. */
  @Test
  void aStagedDatabaseWithoutItsResourceIsClosed() {
    final Path staged = directory.resolve("staged");
    assertTrue(Databases.createXmlDatabase(new DatabaseConfiguration(staged)));
    final Database<XmlResourceSession> database = Databases.openXmlDatabase(staged);

    assertThrows(RuntimeException.class, () -> new StagedDatabase<>(database));

    assertFalse(database.isOpen());
    Databases.removeDatabase(staged);
    assertFalse(Files.exists(staged));
  }

  private static CommitOutcomeUnknownException unknown(final Throwable cause) {
    return new CommitOutcomeUnknownException("staged", "resource", 1, Instant.EPOCH, false, cause);
  }
}
