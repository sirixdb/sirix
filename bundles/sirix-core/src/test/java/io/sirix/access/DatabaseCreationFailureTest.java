/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import java.io.IOException;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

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

  /** Each step of a creation, in its order: the folders, the settings, and what they are moved from. */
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
