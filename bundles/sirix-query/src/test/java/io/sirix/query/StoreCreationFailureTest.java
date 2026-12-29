/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import io.brackit.query.jdm.DocumentException;
import io.brackit.query.node.stream.ArrayStream;
import io.brackit.query.atomic.Str;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.exception.SirixException;
import java.util.Set;
import java.util.Arrays;
import io.sirix.service.json.shredder.JsonShredder;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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

  enum Import {
    JSON_STRINGS, JSON_PATHS, JSON_PARTITIONS, XML_SINGLE, XML_WORKERS, XML_NO_CAUSE;

    void malformed(final Path directory) throws IOException {
      if (this == XML_SINGLE || this == XML_WORKERS || this == XML_NO_CAUSE) {
        final NodeSubtreeParser parser = handler -> {
          if (this == XML_NO_CAUSE) {
            throw new SirixException("invalid XML payload");
          }
          throw new SirixException(new IOException("invalid XML payload"));
        };
        try (var store = BasicXmlDBStore.newBuilder().location(directory).build()) {
          if (this != XML_WORKERS) {
            store.create("bt", parser);
          } else {
            store.create("bt", new ArrayStream<>(new NodeSubtreeParser[] {parser}));
          }
        }
      } else {
        try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
          switch (this) {
            case JSON_STRINGS -> store.createFromJsonStrings("bt", new ArrayStream<>(new Str[] {new Str("[1,")}));
            case JSON_PATHS -> store.createFromPaths("bt",
                new ArrayStream<>(new Path[] {Files.writeString(directory.resolve("bad.json"), "[1,")}));
            case JSON_PARTITIONS -> store.create("bt", Set.of(JsonShredder.createStringReader("[1,")));
            default -> throw new AssertionError(this);
          }
        }
      }
    }
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(Import.class)
  @Verifies("JAPI-311")
  void malformedImportRetainsTheRollbackFailure(final Import load) {
    final IllegalStateException cleanup = new IllegalStateException("rollback denied");
    try {
      final DocumentException failure;
      try (MockedStatic<Databases> databases = mockStatic(Databases.class, invocation -> {
        if (invocation.getMethod().getName().equals("removeDatabase")) {
          throw cleanup;
        }
        return invocation.callRealMethod();
      })) {
        failure = assertThrows(DocumentException.class, () -> load.malformed(directory));
      }
      assertNotNull(failure.getCause(), "the original reason must remain the cause");
      assertEquals(new DocumentException(failure.getCause()).getMessage(), failure.getMessage());
      Throwable reason = failure.getCause();
      while (reason.getCause() != null) {
        reason = reason.getCause();
      }
      if (load == Import.XML_SINGLE || load == Import.XML_WORKERS || load == Import.XML_NO_CAUSE) {
        assertEquals("invalid XML payload", reason.getMessage());
      } else {
        assertTrue(reason instanceof IOException, "malformed JSON must retain its parsing reason");
      }
      assertTrue(Arrays.asList(failure.getSuppressed()).contains(cleanup),
          "the rollback failure must survive translation");
    } finally {
      Databases.removeDatabase(directory.resolve("bt"));
    }
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("TXN-617")
  void aPathTakenByOtherFilesIsRefusedByNameAndLeftAlone(final Model model) throws IOException {
    final Path path = Files.createDirectory(directory.resolve("bt"));
    final Path other = Files.writeString(path.resolve("other.txt"), "kept");

    final DocumentException refusal = assertThrows(DocumentException.class, () -> model.create(directory, "new"));

    final String message = String.valueOf(refusal.getMessage());
    assertTrue(message.contains(path.toRealPath().toString()), message);
    assertTrue(message.contains("other.txt"), message);
    assertEquals("kept", Files.readString(other));
  }

  /** Somebody removed what took the path before the refusal could look at it. */
  @Test
  @Verifies("TXN-617")
  void theRefusalOfAPathThatCannotBeReadNamesItAndTheCause() {
    final Path gone = directory.resolve("bt");

    final DocumentException refusal = TakenDatabasePath.refusal("bt", gone);

    assertTrue(String.valueOf(refusal.getMessage()).contains(gone.toString()), refusal::toString);
    assertInstanceOf(NoSuchFileException.class, refusal.getCause());
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("TXN-617")
  void aFilesystemFailureIsRaisedAndTheExistingDatabaseStays(final Model model) throws IOException {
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
