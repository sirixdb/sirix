/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixDatabaseLockException;
import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import io.sirix.io.DurableFiles;
import java.nio.channels.ClosedByInterruptException;
import org.junit.jupiter.params.provider.EnumSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.BiPredicate;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;

/** TXN-617: {@code false} says that the path is taken and nothing else; a failure is raised. */
@Isolated
final class DatabaseCreationFailureTest {

  private static final IOException FAILURE = new IOException("No space left on device");

  @TempDir
  Path directory;

  @Test
  @Verifies("TXN-617")
  void aTakenDirectoryIsAnsweredWithFalseAndLeftAlone() throws IOException {
    final Path path = Files.createDirectory(directory.resolve("bt"));
    final Path other = Files.writeString(path.resolve("other.txt"), "kept");

    assertFalse(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    assertFalse(Databases.createXmlDatabase(new DatabaseConfiguration(path)));

    assertEquals("kept", Files.readString(other));
    try (var children = Files.list(path)) {
      assertEquals(1, children.count());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"blocker", "blocker/bt"})
  @Verifies("TXN-617")
  void aPathThatCannotBeADirectoryIsAFailure(final String name) throws IOException {
    final Path blocker = Files.writeString(directory.resolve("blocker"), "kept");
    final Path path = directory.resolve(name);

    final SirixIOException failure =
        assertThrows(SirixIOException.class, () -> Databases.createJsonDatabase(new DatabaseConfiguration(path)));

    assertNames(path, failure);
    assertTrue(failure.getCause() instanceof IOException, failure::toString);
    assertEquals("kept", Files.readString(blocker));
  }

  /**
   * Each step of a creation, in its order: the folders, the settings, and what they are moved from.
   */
  @ParameterizedTest
  @ValueSource(strings = {"createDirectories", "createDirectory", "createTempFile"})
  @Verifies("TXN-617")
  void aFailedStepIsRaisedAndLeavesThePathFree(final String step) {
    final Path path = directory.resolve("bt");

    final SirixIOException failure = failing((method, target) -> method.equals(step) && target.startsWith(path),
        () -> assertThrows(SirixIOException.class,
            () -> Databases.createJsonDatabase(new DatabaseConfiguration(path))));

    assertNames(path, failure);
    assertSame(FAILURE, rootCause(failure));
    assertFalse(Files.exists(path), "the attempt left something behind");
    assertCanBeCreated(path);
  }

  @Test
  @Verifies("TXN-617")
  void anExistingDatabaseThatCannotBeListedIsAFailureAndStays() {
    final Path path = directory.resolve("bt");
    assertCanBeCreated(path);

    final SirixIOException failure = failing((method, target) -> method.equals("list") && target.equals(path),
        () -> assertThrows(SirixIOException.class,
            () -> Databases.createJsonDatabase(new DatabaseConfiguration(path))));

    assertNames(path, failure);
    assertSame(FAILURE, rootCause(failure));
    assertTrue(Databases.existsDatabase(path));
  }

  /** What a crash leaves right before the settings take their place: every other file is there. */
  @Test
  @Verifies("TXN-617")
  void aCreationCutOffBeforeItsSettingsIsNoDatabaseAndCanBeRemoved() {
    final Path path = directory.resolve("bt");
    final Path crashed = directory.resolve("crashed");
    failing((method, target) -> {
      if (method.equals("move") && target.startsWith(path)) {
        copy(path, crashed);
        return true;
      }
      return false;
    }, () -> assertThrows(SirixIOException.class, () -> Databases.createJsonDatabase(new DatabaseConfiguration(path))));
    assertTrue(Files.exists(crashed.resolve("resources")), "the creation was not cut off where the test wants it");

    assertFalse(Databases.existsDatabase(crashed));
    Databases.removeDatabase(crashed);

    assertFalse(Files.exists(crashed));
    assertCanBeCreated(crashed);
  }

  @Test
  @Verifies("JAPI-308")
  void createAndOpenAnswersNullForATakenDirectoryAndLeavesItAlone() throws IOException {
    final Path path = Files.createDirectory(directory.resolve("bt"));
    final Path other = Files.writeString(path.resolve("other.txt"), "kept");

    assertNull(Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(path)));
    assertNull(Databases.createAndOpenXmlDatabase(new DatabaseConfiguration(path)));

    assertEquals("kept", Files.readString(other));
  }

  /**
   * Between two holds of the lock another process could take the new database, or make its opening
   * fail.
   */
  @Test
  @Verifies("JAPI-308")
  void createAndOpenHoldsTheOwnershipFromTheCreationOn() {
    final Path path = directory.resolve("bt");
    try (MockedStatic<DatabaseLock> locks = mockStatic(DatabaseLock.class, CALLS_REAL_METHODS)) {
      try (Database<JsonResourceSession> database =
          requireNonNull(Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(path)))) {
        locks.verify(() -> DatabaseLock.acquire(any()), times(1));
        assertTrue(database.listResources().isEmpty());
        assertThrows(SirixDatabaseLockException.class, () -> DatabaseLock.acquire(path));
      }
      DatabaseLock.acquire(path).close();
    }
  }

  @Test
  @Verifies("TXN-617")
  void aNewDatabaseThatCannotBeOpenedLeavesThePathFree() {
    final Path path = directory.resolve("bt");
    final IllegalStateException unreadable = new IllegalStateException("unreadable settings");

    final SirixIOException failure;
    try (MockedStatic<DatabaseConfiguration> settings = mockStatic(DatabaseConfiguration.class, invocation -> {
      if (invocation.getMethod().getName().equals("deserialize")) {
        throw unreadable;
      }
      return invocation.callRealMethod();
    })) {
      failure = assertThrows(SirixIOException.class,
          () -> Databases.createAndOpenXmlDatabase(new DatabaseConfiguration(path)));
    }

    assertNames(path, failure);
    assertSame(unreadable, rootCause(failure));
    assertFalse(Files.exists(path), "the attempt left something behind");
    assertCanBeCreated(path);
  }

  enum Creation {
    JSON, XML, OPEN_JSON, OPEN_XML;

    void create(final Path path) {
      final DatabaseConfiguration configuration = new DatabaseConfiguration(path);
      switch (this) {
        case JSON -> assertTrue(Databases.createJsonDatabase(configuration));
        case XML -> assertTrue(Databases.createXmlDatabase(configuration));
        case OPEN_JSON -> requireNonNull(Databases.createAndOpenJsonDatabase(configuration)).close();
        case OPEN_XML -> requireNonNull(Databases.createAndOpenXmlDatabase(configuration)).close();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Creation.class)
  @Verifies("TXN-617")
  void interruptedSettingsCreationLeavesThePathFree(final Creation creation) {
    final Path path = directory.resolve("interrupted");
    final ClosedByInterruptException interrupted = new ClosedByInterruptException();
    try {
      final SirixIOException failure;
      try (MockedStatic<DurableFiles> barriers = mockStatic(DurableFiles.class, invocation -> {
        if (invocation.getMethod().getName().equals("forceFile")) {
          Thread.currentThread().interrupt();
          throw new SirixIOException("interrupted settings force", interrupted);
        }
        return invocation.callRealMethod();
      })) {
        failure = assertThrows(SirixIOException.class, () -> creation.create(path));
      }
      assertSame(interrupted, rootCause(failure));
      assertNames(path, failure);
      assertTrue(Thread.currentThread().isInterrupted());
      assertFalse(Files.exists(path), "interrupted creation left its name occupied");
      assertEquals(0, failure.getCause().getSuppressed().length);
    } finally {
      Thread.interrupted();
    }
    creation.create(path);
  }

  private static void copy(final Path source, final Path target) {
    try (var paths = Files.walk(source)) {
      for (final Path path : paths.toList()) {
        Files.copy(path, target.resolve(source.relativize(path)));
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void assertCanBeCreated(final Path path) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.listResources().isEmpty());
    }
  }

  private static void assertNames(final Path path, final SirixIOException failure) {
    assertTrue(String.valueOf(failure.getMessage()).contains(path.toString()), failure::toString);
  }

  private static Throwable rootCause(final Throwable failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  private static SirixIOException failing(final BiPredicate<String, Path> step,
      final Supplier<SirixIOException> action) {
    try (MockedStatic<Files> files = mockStatic(Files.class, invocation -> {
      if (invocation.getArguments().length > 0 && invocation.getArgument(0) instanceof Path target
          && step.test(invocation.getMethod().getName(), target)) {
        throw FAILURE;
      }
      return invocation.callRealMethod();
    })) {
      return action.get();
    }
  }
}
