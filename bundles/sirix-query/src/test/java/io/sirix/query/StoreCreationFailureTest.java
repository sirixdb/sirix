/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/** TXN-617, seen from the stores: what is refused is named, and a failure removes nothing. */
@Isolated
final class StoreCreationFailureTest {

  enum Model {
    JSON {
      @Override
      void create(final Path location, final String content) {
        try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build()) {
          store.create("bt", "contracts", "[\"" + content + "\"]");
        }
      }
    },
    XML {
      @Override
      void create(final Path location, final String content) {
        try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build()) {
          store.create("bt", "contracts", new DocumentParser("<a>" + content + "</a>"));
        }
      }
    };

    abstract void create(Path location, String content);
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource
  @Verifies("TXN-617")
  void aPathTakenByOtherFilesIsRefusedByNameAndLeftAlone(final Model model) throws IOException {
    final Path path = Files.createDirectory(directory.resolve("bt"));
    final Path other = Files.writeString(path.resolve("other.txt"), "kept");

    final DocumentException refusal =
        assertThrows(DocumentException.class, () -> model.create(directory, "new"));

    final String message = String.valueOf(refusal.getMessage());
    assertTrue(message.contains(path.toRealPath().toString()), message);
    assertTrue(message.contains("other.txt"), message);
    assertEquals("kept", Files.readString(other));
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("TXN-617")
  void aFilesystemFailureIsRaisedBeforeTheExistingDatabaseIsRemoved(final Model model) throws IOException {
    model.create(directory, "old");
    final Path path = directory.resolve("bt").toRealPath();
    final IOException unreadable = new IOException("Input/output error");

    final DocumentException failure;
    try (MockedStatic<Files> files = mockStatic(Files.class, invocation -> {
      if (invocation.getMethod().getName().equals("list") && path.equals(invocation.getArgument(0))) {
        throw unreadable;
      }
      return invocation.callRealMethod();
    })) {
      failure = assertThrows(DocumentException.class, () -> model.create(directory, "new"));
    }

    assertTrue(String.valueOf(failure.getMessage()).contains(path.toString()), failure::toString);
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertSame(unreadable, cause);
    assertTrue(Databases.existsDatabase(path), "the existing database is gone");
  }
}
