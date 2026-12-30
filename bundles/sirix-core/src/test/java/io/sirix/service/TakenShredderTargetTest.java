/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.SirixIOException;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import java.io.FileNotFoundException;
import java.util.List;
import java.util.stream.Stream;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.events.StartElement;
import org.junit.jupiter.params.provider.ValueSource;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.WikipediaImport;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.StandardOpenOption;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static java.util.Objects.requireNonNull;
import static org.mockito.Mockito.mockStatic;

/** JAPI-311 for the command-line tools: none replaces the database at its target. */
final class TakenShredderTargetTest {

  enum Tool {
    GSON("[1, 2]", "[1, ") {
      @Override
      void run(final String... arguments) {
        JsonShredder.main(arguments);
      }
    },
    JACKSON("[1, 2]", "[1, ") {
      @Override
      void run(final String... arguments) {
        JacksonJsonShredder.main(arguments);
      }
    },
    XML("<a><b/></a>", "<a><b/>") {
      @Override
      void run(final String... arguments) throws Exception {
        XmlShredder.main(arguments);
      }
    },
    WIKIPEDIA("<mediawiki/>", "<mediawiki><page>") {
      @Override
      void run(final String... arguments) {
        WikipediaImport.main(arguments);
      }
    };

    private final String input;
    private final String malformed;

    Tool(final String input, final String malformed) {
      this.input = input;
      this.malformed = malformed;
    }

    abstract void run(String... arguments) throws Exception;
  }

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void anExistingTargetIsRefusedBeforeTheInputIsOpened(final Tool tool) {
    final Path target = directory.resolve("target");
    storeTwoRevisions(target);

    final SirixUsageException refusal = assertThrows(SirixUsageException.class,
        () -> tool.run(directory.resolve("no such input").toString(), target.toString()));

    final String message = String.valueOf(refusal.getMessage());
    assertTrue(message.contains(target + " already exists"), message);
    assertEquals("[1]", read(target, 1));
    assertEquals("[2,1]", read(target, 2));
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aFailedImportLeavesTheTargetFree(final Tool tool) throws Exception {
    final Path target = directory.resolve("target");
    final Path input = directory.resolve("input");

    assertThrows(Exception.class, () -> tool.run(input.toString(), target.toString()), "a missing input");
    assertFalse(Files.exists(target), "a missing input left a database behind");

    Files.writeString(input, tool.malformed);
    assertThrows(Exception.class, () -> tool.run(input.toString(), target.toString()), "a malformed input");
    assertFalse(Files.exists(target), "a malformed input left a database behind");
    assertNotOpen(input);

    Files.writeString(input, tool.input);
    tool.run(input.toString(), target.toString());
    assertTrue(Databases.existsDatabase(target));
    assertGivenUp(target);
  }

  /**
   * Windows refuses to delete a file that is open, so the temporary directory shows it there; Linux
   * lists the files a process has open.
   */
  private static void assertNotOpen(final Path file) throws IOException {
    final Path descriptors = Path.of("/proc/self/fd");
    if (Files.isDirectory(descriptors)) {
      try (Stream<Path> open = Files.list(descriptors)) {
        assertEquals(0, open.filter(descriptor -> isLinkTo(descriptor, file)).count(), "the input is still open");
      }
    }
  }

  private static boolean isLinkTo(final Path descriptor, final Path file) {
    try {
      return Files.readSymbolicLink(descriptor).equals(file.toRealPath());
    } catch (final IOException closedMeanwhile) {
      return false;
    }
  }

  /** What another process would find: the lock of the database is free. */
  private static void assertGivenUp(final Path target) throws IOException {
    try (FileChannel lock = FileChannel.open(target.resolve(".lock"), StandardOpenOption.WRITE);
        FileLock free = lock.tryLock()) {
      assertNotNull(free);
    }
  }

  @Test
  @Verifies("JAPI-311")
  void aFailedRemovalIsAttachedToTheFailureOfTheImport() {
    final Path target = directory.resolve("target");
    final IOException failure = new IOException("the import failed");
    final IllegalStateException removal = new IllegalStateException("the removal failed");
    final Database<JsonResourceSession> created =
        requireNonNull(Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(target)));

    try (MockedStatic<Databases> databases = mockStatic(Databases.class, invocation -> {
      if (invocation.getMethod().getName().equals("removeDatabase")) {
        throw removal;
      }
      return invocation.callRealMethod();
    })) {
      assertSame(failure, assertThrows(IOException.class, () -> ShredderTarget.fill(target, created, database -> {
        throw failure;
      })));
    }

    assertEquals(List.of(removal), List.of(failure.getSuppressed()));
    assertFalse(created.isOpen(), "the database stays held");
  }

  @Test
  @Verifies("JAPI-311")
  void theFailureOfTheImportIsTheOneThatIsRaised() {
    final Path target = directory.resolve("target");
    final IOException failure = new IOException("the import failed");

    assertSame(failure, assertThrows(IOException.class, () -> ShredderTarget.fill(target,
        Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(target)), database -> {
          throw failure;
        })));

    assertFalse(Files.exists(target));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Verifies("JAPI-311")
  @SuppressWarnings("unchecked")
  void rollbackFinishesBeforeAnotherUserCanCommit(final boolean interrupted) {
    final Path target = directory.resolve("target");
    final Database<JsonResourceSession> real = Databases.createAndOpenJsonDatabase(new DatabaseConfiguration(target));
    final Database<JsonResourceSession> handle = mock(Database.class, delegatesTo(real));
    final AtomicBoolean anotherUserCommitted = new AtomicBoolean();
    doAnswer(invocation -> {
      real.close();
      if (Files.exists(target)) {
        try (var next = Databases.openJsonDatabase(target)) {
          next.createResource(ResourceConfiguration.newBuilder("another-user").build());
          try (var session = next.beginResourceSession("another-user"); var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[42]"));
            writer.commit();
            anotherUserCommitted.set(true);
          }
        }
      }
      return null;
    }).when(handle).close();
    final IOException failure = new IOException("failed load");
    try {
      assertSame(failure, assertThrows(IOException.class, () -> ShredderTarget.fill(target, handle, database -> {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
        throw failure;
      })));
      assertEquals(interrupted, Thread.currentThread().isInterrupted());
      assertEquals(0, failure.getSuppressed().length);
      assertFalse(anotherUserCommitted.get(), "ownership was released while rollback could still delete a commit");
      assertFalse(Files.exists(target), "rollback must finish before close gives another user the path");
    } finally {
      Thread.interrupted();
      real.close();
    }
  }

  @Test
  @Verifies("JAPI-311")
  void wikipediaConstructorFailureLeavesTheNameFreeForRetry() throws Exception {
    final Path target = directory.resolve("target");
    final Path input = directory.resolve("missing.xml");
    final SirixIOException failure = assertThrows(SirixIOException.class, () -> new WikipediaImport(input, target));
    assertTrue(failure.getCause() instanceof FileNotFoundException);
    assertFalse(Files.exists(target));
    Files.writeString(input, "<mediawiki/>");
    final XMLEventFactory events = XMLEventFactory.newInstance();
    final List<StartElement> elements = List.of(events.createStartElement("", "", "timestamp"),
        events.createStartElement("", "", "page"), events.createStartElement("", "", "revision"),
        events.createStartElement("", "", "id"), events.createStartElement("", "", "text"));
    new WikipediaImport(input, target).importData(WikipediaImport.DateBy.HOURS, elements);
    try (var database = Databases.openXmlDatabase(target)) {
      assertTrue(database.existsResource("shredded"));
    }
    assertGivenUp(target);
  }

  private static void storeTwoRevisions(final Path target) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(target)));
    try (var database = Databases.openJsonDatabase(target)) {
      database.createResource(ResourceConfiguration.newBuilder("shredded").build());
      try (var session = database.beginResourceSession("shredded"); var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.insertNumberValueAsFirstChild(2);
        wtx.commit();
      }
    }
  }

  private static String read(final Path target, final int revision) {
    try (var database = Databases.openJsonDatabase(target); var session = database.beginResourceSession("shredded")) {
      final StringWriter out = new StringWriter();
      JsonSerializer.newBuilder(session, out, revision).build().call();
      return out.toString();
    }
  }
}
