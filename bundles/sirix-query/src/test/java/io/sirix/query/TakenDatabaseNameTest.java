/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import com.fasterxml.jackson.core.JsonFactory;
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.json.Array;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.access.Databases;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import io.sirix.io.DurableFiles;
import io.sirix.exception.SirixIOException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.mockito.MockedStatic;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * JAPI-311: no {@code create} of a store replaces a database, and a creation that fails frees its
 * name.
 */
final class TakenDatabaseNameTest {

  private static final String NAME = "bt";
  private static final String RESOURCE = "contracts";
  private static final int RACERS = 4;
  private static final int THREAD_ROUNDS = 25;
  private static final int PROCESS_ROUNDS = 40;

  enum Model {
    JSON {
      @Override
      void create(final Path location, final String content) {
        try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build()) {
          store.create(NAME, RESOURCE, "[\"" + content + "\"]");
        }
      }

      @Override
      void addForeign(final Path database, final String name, final String content) {
        try (var opened = Databases.openJsonDatabase(database)) {
          assertTrue(opened.createResource(ResourceConfiguration.newBuilder(name).build()));
          try (var session = opened.beginResourceSession(name); var wtx = session.beginNodeTrx()) {
            wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text(content)));
          }
        }
      }

      @Override
      OpenDocument open(final Path database, final String name) {
        final var opened = Databases.openJsonDatabase(database);
        final JsonResourceSession session = opened.beginResourceSession(name);
        return new OpenDocument() {
          @Override
          public void prepend(final String content) {
            try (JsonNodeTrx wtx = session.beginNodeTrx()) {
              wtx.moveToDocumentRoot();
              wtx.moveToFirstChild();
              wtx.insertStringValueAsFirstChild(content);
              wtx.commit();
            }
          }

          @Override
          public String read(final int revision) {
            final StringWriter out = new StringWriter();
            JsonSerializer.newBuilder(session, out, revision).build().call();
            return out.toString();
          }

          @Override
          public int revisions() {
            return session.getMostRecentRevisionNumber();
          }

          @Override
          public void close() {
            session.close();
            opened.close();
          }
        };
      }

      @Override
      String text(final String... contents) {
        return "[\"" + String.join("\",\"", contents) + "\"]";
      }
    },
    XML {
      @Override
      void create(final Path location, final String content) {
        try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build()) {
          store.create(NAME, RESOURCE, new DocumentParser("<a><" + content + "/></a>"));
        }
      }

      @Override
      void addForeign(final Path database, final String name, final String content) {
        try (var opened = Databases.openXmlDatabase(database)) {
          assertTrue(opened.createResource(ResourceConfiguration.newBuilder(name).build()));
          try (var session = opened.beginResourceSession(name); var wtx = session.beginNodeTrx()) {
            wtx.insertElementAsFirstChild(new QNm("a"));
            wtx.insertElementAsFirstChild(new QNm(content));
            wtx.commit();
          }
        }
      }

      @Override
      OpenDocument open(final Path database, final String name) {
        final var opened = Databases.openXmlDatabase(database);
        final XmlResourceSession session = opened.beginResourceSession(name);
        return new OpenDocument() {
          @Override
          public void prepend(final String content) {
            try (XmlNodeTrx wtx = session.beginNodeTrx()) {
              wtx.moveToDocumentRoot();
              wtx.moveToFirstChild();
              wtx.insertElementAsFirstChild(new QNm(content));
              wtx.commit();
            }
          }

          @Override
          public String read(final int revision) {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            XmlSerializer.newBuilder(session, out, revision).build().call();
            return out.toString(StandardCharsets.UTF_8);
          }

          @Override
          public int revisions() {
            return session.getMostRecentRevisionNumber();
          }

          @Override
          public void close() {
            session.close();
            opened.close();
          }
        };
      }

      @Override
      String text(final String... contents) {
        return "<a><" + String.join("/><", contents) + "/></a>";
      }
    };

    abstract void create(Path location, String content);

    /**
     * Store {@code content} as the resource {@code name} of the database at {@code database}, not using
     * a store.
     */
    abstract void addForeign(Path database, String name, String content);

    abstract OpenDocument open(Path database, String name);

    OpenDocument open(final Path database) {
      return open(database, RESOURCE);
    }

    abstract String text(String... contents);
  }

  private interface OpenDocument extends AutoCloseable {
    void prepend(String content);

    String read(int revision);

    int revisions();

    @Override
    void close();
  }

  /** What a call is given to load. */
  private interface Input {
    String text();

    Path file();

    Reader reader();

    InputStream stream();

    <T> Stream<T> items(Callable<T> item);
  }

  /** An input that fails the test when a call opens or reads it. */
  private record Untouched(Path directory) implements Input {
    @Override
    public String text() {
      return "neither JSON nor XML";
    }

    @Override
    public Path file() {
      return directory.resolve("no such input");
    }

    @Override
    public Reader reader() {
      return new Reader() {
        @Override
        public int read(final char[] buffer, final int offset, final int length) {
          throw new AssertionError("the input was read");
        }

        @Override
        public void close() {
          throw new AssertionError("the input was closed");
        }
      };
    }

    @Override
    public InputStream stream() {
      return new InputStream() {
        @Override
        public int read() {
          throw new AssertionError("the input was read");
        }
      };
    }

    @Override
    public <T> Stream<T> items(final Callable<T> item) {
      return new Stream<>() {
        @Override
        public T next() {
          throw new AssertionError("the input was read");
        }

        @Override
        public void close() {
          throw new AssertionError("the input was closed");
        }
      };
    }
  }

  private static class Text implements Input {
    private final Path file;
    private final String text;

    Text(final Path file, final String text) {
      this.file = file;
      this.text = text;
    }

    @Override
    public Path file() {
      return file;
    }

    @Override
    public String text() {
      return text;
    }

    static Text at(final Path directory, final String text) throws IOException {
      return new Text(Files.writeString(directory.resolve("input"), text), text);
    }

    @Override
    public Reader reader() {
      return new StringReader(text);
    }

    @Override
    public InputStream stream() {
      return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public <T> Stream<T> items(final Callable<T> item) {
      return new Stream<>() {
        private boolean delivered;

        @Override
        public @Nullable T next() {
          if (delivered) {
            return null;
          }
          delivered = true;
          try {
            return item.call();
          } catch (final Exception e) {
            throw new DocumentException(e);
          }
        }

        @Override
        public void close() {
          // Nothing is open.
        }
      };
    }
  }

  @FunctionalInterface
  private interface JsonCreation {
    void run(BasicJsonDBStore store, Input input) throws IOException;
  }

  @FunctionalInterface
  private interface XmlCreation {
    void run(BasicXmlDBStore store, Input input);
  }

  /** One way to create the database, with a store of its own. */
  private record Call(Model model, StoreCall action) {
  }

  @FunctionalInterface
  private interface StoreCall {
    void run(Path location, Input input) throws IOException;
  }

  private static Call json(final JsonCreation creation) {
    return new Call(Model.JSON, (location, input) -> {
      try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build()) {
        creation.run(store, input);
      }
    });
  }

  private static Call xml(final XmlCreation creation) {
    return new Call(Model.XML, (location, input) -> {
      try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(location).build()) {
        creation.run(store, input);
      }
    });
  }

  /** Every way to create a database with content. */
  enum Creation {
    STRING(json((store, input) -> store.create(NAME, input.text()))), STRING_WITH_OPTIONS(
        json((store, input) -> store.create(NAME, input.text(), noOptions()))), NAMED_STRING(
            json((store, input) -> store.create(NAME, RESOURCE, input.text()))), NAMED_STRING_WITH_OPTIONS(
                json((store, input) -> store.create(NAME, RESOURCE, input.text(), noOptions()))), FILE(
                    json((store, input) -> store.create(NAME, input.file()))), FILE_WITH_OPTIONS(
                        json((store, input) -> store.create(NAME, input.file(), noOptions()))), NAMED_FILE(json(
                            (store, input) -> store.create(NAME, RESOURCE, input.file()))), NAMED_FILE_WITH_OPTIONS(
                                json((store, input) -> store.create(NAME, RESOURCE, input.file(), noOptions()))), GSON(
                                    json((store, input) -> store.create(NAME, RESOURCE, new JsonReader(
                                        input.reader())))), GSON_SET(json((store, input) -> store.create(NAME,
                                            Set.of(new JsonReader(input.reader()))))), JACKSON(
                                                json((store, input) -> store.create(NAME, RESOURCE,
                                                    new JsonFactory().createParser(input.reader())))), PARALLEL_READER(
                                                        json((store, input) -> store.createParallel(NAME, RESOURCE,
                                                            input.reader()))), PARALLEL_STREAM(
                                                                json((store, input) -> store.createParallel(NAME,
                                                                    RESOURCE, input.stream()))), PATHS(json(
                                                                        (store, input) -> store.createFromPaths(NAME,
                                                                            input.items(input::file)))), URIS(json(
                                                                                (store, input) -> store.createFromUris(
                                                                                    NAME,
                                                                                    List.of(input.file()
                                                                                                 .toUri()
                                                                                                 .toString()),
                                                                                    noOptions()))), JSON_STRINGS(
                                                                                        json((store,
                                                                                            input) -> store.createFromJsonStrings(
                                                                                                NAME,
                                                                                                input.items(
                                                                                                    () -> new Str(
                                                                                                        input.text()))))), XML_PARSER(
                                                                                                            xml((store,
                                                                                                                input) -> store.create(
                                                                                                                    NAME,
                                                                                                                    new DocumentParser(
                                                                                                                        input.stream())))), NAMED_XML_PARSER(
                                                                                                                            xml((
                                                                                                                                store,
                                                                                                                                input) -> store.create(
                                                                                                                                    NAME,
                                                                                                                                    RESOURCE,
                                                                                                                                    new DocumentParser(
                                                                                                                                        input.stream())))), XML_PARSERS(
                                                                                                                                            xml((
                                                                                                                                                store,
                                                                                                                                                input) -> store.create(
                                                                                                                                                    NAME,
                                                                                                                                                    input.<NodeSubtreeParser>items(
                                                                                                                                                        () -> new DocumentParser(
                                                                                                                                                            input.stream())))));

    private final Model model;
    private final StoreCall action;

    Creation(final Call call) {
      this.model = call.model();
      this.action = call.action();
    }

    void run(final Path location, final Input input) throws IOException {
      action.run(location, input);
    }

    private static ArrayObject noOptions() {
      return new ArrayObject(new QNm[0], new Sequence[0]);
    }
  }

  @TempDir
  Path directory;

  /** Failures name resolved paths, and the temporary directory can be a link, as it is on macOS. */
  @BeforeEach
  void resolveTheDirectory() throws IOException {
    directory = directory.toRealPath();
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void aResourceIoFailureFreesItsName(final Model model) {
    resourceFailure(model, false, false);
    resourceFailure(model, false, true);
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void aResourceIoFailureWithFailedCleanupFreesItsName(final Model model) {
    resourceFailure(model, true, false);
  }

  @Test
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void announcingMoreResourcesRetainsOwnershipOfAnUnfinishedResource() throws IOException {
    final Path path = directory.resolve(NAME);
    final var configuration = new DatabaseConfiguration(path);
    try (var created = NewDatabase.create(NAME, configuration, Databases::createAndOpenJsonDatabase, () -> {
      Databases.removeDatabase(path);
    }, new CreationRollback(NAME))) {
      created.expectResources(List.of(RESOURCE));
      Files.createDirectory(path.resolve("resources").resolve(RESOURCE));
      created.expectResources(List.of("next"));
    }
    assertFalse(Files.exists(path));
  }

  private void resourceFailure(final Model model, final boolean failCleanup, final boolean structure) {
    final Path resource = directory.resolve(NAME).resolve("resources").resolve(RESOURCE);
    final AtomicBoolean failed = new AtomicBoolean();
    final AtomicBoolean cleanupFailed = new AtomicBoolean();
    final MutationAuthorizer authorizer = mock(MutationAuthorizer.class);
    final RuntimeException failure;
    try (MockedStatic<DurableFiles> durable = resourceFailures(resource, failCleanup, failed, cleanupFailed);
        MockedStatic<Files> files = mockStatic(Files.class, invocation -> {
          if (structure && invocation.getMethod().getName().equals("createFile")
              && ((Path) invocation.getArgument(0)).startsWith(resource) && failed.compareAndSet(false, true)) {
            throw new IOException("resource structure refused");
          }
          return invocation.callRealMethod();
        })) {
      failure = assertThrows(RuntimeException.class,
          () -> MutationAuthorization.where(authorizer).run(() -> model.create(directory, "new")));
    }
    assertTrue(failed.get());
    assertEquals(failCleanup, cleanupFailed.get());
    assertFalse(failure.toString().contains("another user"), failure::toString);
    if (structure) {
      assertTrue(failure.getMessage().contains("the resource " + RESOURCE + " could not be created"),
          failure::toString);
    } else {
      Throwable reason = failure;
      while (reason.getCause() != null) {
        reason = reason.getCause();
      }
      assertEquals("resource persistence refused", reason.getMessage());
    }
    verifyNoInteractions(authorizer);
    assertFalse(Files.exists(directory.resolve(NAME)), "the failed resource kept the database name");
    model.create(directory, "retry");
    Databases.removeDatabase(directory.resolve(NAME));
  }

  private static MockedStatic<DurableFiles> resourceFailures(final Path resource, final boolean failCleanup,
      final AtomicBoolean failed, final AtomicBoolean cleanupFailed) {
    return mockStatic(DurableFiles.class, invocation -> {
      final String method = invocation.getMethod().getName();
      if (method.equals("syncDirectory") && resource.equals(invocation.getArgument(0))
          && failed.compareAndSet(false, true)) {
        throw new SirixIOException(new IOException("resource persistence refused"));
      }
      if (failCleanup && method.equals("rename") && resource.equals(invocation.getArgument(0))
          && cleanupFailed.compareAndSet(false, true)) {
        throw new IOException("resource cleanup refused");
      }
      return invocation.callRealMethod();
    });
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  @Verifies("TXN-617")
  void aResourceThatWinsTheCreationRaceKeepsItsRevisions(final Model model) {
    final Path database = directory.resolve(NAME);
    final Path resource = database.resolve("resources").resolve(RESOURCE);
    final int[] looks = {0};
    final AtomicBoolean inserted = new AtomicBoolean();
    try (MockedStatic<Files> files = mockStatic(Files.class, invocation -> {
      if (invocation.getMethod().getName().equals("exists") && resource.equals(invocation.getArgument(0))
          && ++looks[0] == 2 && inserted.compareAndSet(false, true)) {
        model.addForeign(database, RESOURCE, "first");
        try (OpenDocument foreign = model.open(database)) {
          foreign.prepend("second");
        }
      }
      return invocation.callRealMethod();
    })) {
      assertThrows(DocumentException.class, () -> model.create(directory, "new"));
    }
    assertTrue(inserted.get());
    try (OpenDocument foreign = model.open(database)) {
      assertEquals(2, foreign.revisions());
      assertEquals(model.text("first"), foreign.read(1));
      assertEquals(model.text("second", "first"), foreign.read(2));
    }
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aTakenNameIsRefusedBeforeAnythingIsReadOrChanged(final Creation creation) throws IOException {
    final Path location = Files.createDirectory(directory.resolve("store"));
    final Path database = location.resolve(NAME);
    creation.model.create(location, "first");
    try (OpenDocument open = creation.model.open(database)) {
      open.prepend("second");
      final Map<String, String> before = files(database);

      final DocumentException refusal =
          assertThrows(DocumentException.class, () -> creation.run(location, new Untouched(directory)));

      final String message = String.valueOf(refusal.getMessage());
      for (final String part : List.of("Database " + NAME + " already exists", "drop(\"" + NAME + "\")",
          "lookup(\"" + NAME + "\").add(")) {
        assertTrue(message.contains(part), message);
      }
      assertEquals(before, files(database), "the refusal changed the database");
      assertEquals(creation.model.text("second", "first"), open.read(2), "a caller that has it open lost it");
      open.prepend("third");
    }
    try (OpenDocument reopened = creation.model.open(database)) {
      assertEquals(creation.model.text("first"), reopened.read(1));
      assertEquals(creation.model.text("second", "first"), reopened.read(2));
      assertEquals(creation.model.text("third", "second", "first"), reopened.read(3));
    }
  }

  @Test
  @Verifies("JAPI-311")
  void theStoreThatHoldsTheDatabaseKeepsItUsableAfterItsOwnRefusal() {
    try (BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(directory.resolve("xml")).build()) {
      final JsonDBCollection jsonCollection = json.create(NAME, RESOURCE, "[\"old\"]");
      final XmlDBCollection xmlCollection = xml.create(NAME, RESOURCE, new DocumentParser("<old/>"));

      assertThrows(DocumentException.class, () -> json.create(NAME, RESOURCE, "[\"new\"]"));
      assertThrows(DocumentException.class, () -> json.create(NAME));
      assertThrows(DocumentException.class, () -> xml.create(NAME, RESOURCE, new DocumentParser("<new/>")));
      assertThrows(DocumentException.class, () -> xml.create(NAME));

      assertEquals("old", ((Str) ((Array) jsonCollection.getDocument(RESOURCE)).at(0)).stringValue());
      assertEquals("old", xmlCollection.getDocument(RESOURCE).getFirstChild().getName().stringValue());
      jsonCollection.add("next", new JsonReader(new StringReader("[]")));
      assertEquals(2, requireNonNull(json.lookup(NAME)).getDocumentCount());
    }
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aCreationThatFailsRemovesOnlyWhatItMade(final Creation creation) throws IOException {
    final Path location = Files.createDirectory(directory.resolve("store"));
    final Path neighbour = Files.createDirectory(location.resolve("neighbour"));
    creation.model.create(neighbour, "kept");
    final Map<String, String> before = files(neighbour);
    final Input malformed = Text.at(directory, creation.model == Model.JSON
        ? "[\"first\", "
        : "<a><first/>");

    assertThrows(RuntimeException.class, () -> creation.run(location, malformed));

    assertFalse(Files.exists(location.resolve(NAME)), "the failed creation left its database behind");
    assertEquals(before, files(neighbour));
    creation.model.create(location, "good");
    try (OpenDocument created = creation.model.open(location.resolve(NAME))) {
      assertEquals(creation.model.text("good"), created.read(1));
    }
  }

  /** The removal of a resource fails while the loader takes back what it has created. */
  @ParameterizedTest
  @EnumSource(names = {"GSON_SET", "PATHS", "URIS"})
  @Verifies("JAPI-311")
  void aCreationThatFailsFreesItsNameAlthoughTheLoaderLeftAResource(final Creation creation) throws IOException {
    final Path database = directory.resolve(NAME);
    final Input malformed = Text.at(directory, "[\"first\", ");
    final AtomicBoolean refused = new AtomicBoolean();

    try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, invocation -> {
      if (invocation.getMethod().getName().equals("rename")
          && ((Path) invocation.getArgument(0)).getFileName().toString().equals("resource1")
          && refused.compareAndSet(false, true)) {
        throw new IOException("Device or resource busy");
      }
      return invocation.callRealMethod();
    })) {
      assertThrows(RuntimeException.class, () -> creation.run(directory, malformed));
    }

    assertTrue(refused.get(), "the premise: the loader could not take its resource back");
    assertFalse(Files.exists(database), "the failed creation left its database behind");
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aCreationThatIsInterruptedFreesItsNameAndStaysInterrupted(final Model model) throws IOException {
    final Input input = beforeEachItem(Text.at(directory, "<\""), Thread.currentThread()::interrupt);

    try {
      assertThrows(RuntimeException.class, () -> streaming(model).run(directory, input));

      assertTrue(Thread.currentThread().isInterrupted(), "the caller does not learn of the interrupt");
    } finally {
      Thread.interrupted();
    }
    assertFalse(Files.exists(directory.resolve(NAME)), "the failed creation left its database behind");
  }

  /** The other resource has the name this call is about to use, and the input is good. */
  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aCreationDoesNotWriteIntoAResourceSomebodyElsePutIntoTheDatabase(final Model model) throws IOException {
    final Path database = directory.resolve(NAME);
    final Input input =
        beforeEachItem(Text.at(directory, model.text("new")), () -> model.addForeign(database, "resource1", "kept"));

    final DocumentException refusal =
        assertThrows(DocumentException.class, () -> streaming(model).run(directory, input));

    assertTrue(String.valueOf(refusal.getMessage()).contains("resource1"), refusal::toString);
    assertEquals(Set.of("resource1"), resources(database));
    try (OpenDocument foreign = model.open(database, "resource1")) {
      assertEquals(model.text("kept"), foreign.read(foreign.revisions()));
    }
  }

  /**
   * The rule for writing a resource that exists holds for one that appears during the creation, too.
   */
  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aCallerWithoutTheRightToWriteTheOtherResourceIsRefusedForThat(final Model model) throws IOException {
    final Path database = directory.resolve(NAME);
    final Input input =
        beforeEachItem(Text.at(directory, model.text("new")), () -> model.addForeign(database, "resource1", "kept"));
    final SecurityException refusal = new SecurityException("MODIFY refused");
    final MutationAuthorizer createOnly = mock(MutationAuthorizer.class);
    doThrow(refusal).when(createOnly).authorizeWrite(NAME, "resource1");

    final SecurityException raised =
        assertThrows(SecurityException.class, () -> MutationAuthorization.where(createOnly).call(() -> {
          streaming(model).run(directory, input);
          return null;
        }));

    assertSame(refusal, raised);
    assertEquals(Set.of("resource1"), resources(database));
  }

  private static Creation streaming(final Model model) {
    return model == Model.JSON
        ? Creation.JSON_STRINGS
        : Creation.XML_PARSERS;
  }

  /**
   * {@code input}, with {@code action} run on the thread that holds the database before an item is
   * delivered.
   */
  private static Input beforeEachItem(final Text input, final Runnable action) {
    return new Text(input.file(), input.text()) {
      @Override
      public <T> Stream<T> items(final Callable<T> item) {
        return super.items(() -> {
          action.run();
          return item.call();
        });
      }
    };
  }

  /** The input brings the other resource in, on the thread that holds the database. */
  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void aCreationThatFailsKeepsAResourceSomebodyElsePutIntoTheDatabase(final Model model) throws IOException {
    final Path database = directory.resolve(NAME);
    final Creation creation = streaming(model);
    final Input input = beforeEachItem(Text.at(directory, "<\""), () -> model.addForeign(database, RESOURCE, "kept"));

    assertThrows(RuntimeException.class, () -> creation.run(directory, input));

    try (OpenDocument foreign = model.open(database)) {
      assertEquals(model.text("kept"), foreign.read(1));
    }
    assertEquals(Set.of(RESOURCE), resources(database));
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("JAPI-311")
  void oneOfSeveralThreadsWinsAName(final Model model) throws Exception {
    try (ExecutorService racers = Executors.newFixedThreadPool(RACERS)) {
      for (int round = 0; round < THREAD_ROUNDS; round++) {
        final Path location = Files.createDirectory(directory.resolve("round" + round));
        final CyclicBarrier start = new CyclicBarrier(RACERS);
        final List<Future<@Nullable String>> outcomes = new ArrayList<>();
        for (int racer = 0; racer < RACERS; racer++) {
          final String content = "racer" + racer;
          outcomes.add(racers.submit(() -> {
            start.await(30, TimeUnit.SECONDS);
            return race(model, location, content);
          }));
        }
        final List<String> winners = new ArrayList<>();
        for (final Future<@Nullable String> outcome : outcomes) {
          final String winner = outcome.get(60, TimeUnit.SECONDS);
          if (winner != null) {
            winners.add(winner);
          }
        }
        assertEquals(1, winners.size(), () -> "winners: " + winners);
        assertContent(model, location, winners.getFirst());
      }
    }
  }

  @Test
  @Verifies("JAPI-311")
  void oneOfTwoProcessesWinsAName() throws Exception {
    final List<Process> children = new ArrayList<>();
    try {
      for (int racer = 0; racer < 2; racer++) {
        children.add(startRacer(racer));
      }
      for (int racer = 0; racer < 2; racer++) {
        assertTrue(children.get(racer).waitFor(120, TimeUnit.SECONDS), "a racer stalled: " + output(racer));
        assertEquals(0, children.get(racer).exitValue(), output(racer));
      }
    } finally {
      for (final Process child : children) {
        child.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
      }
    }
    for (int round = 0; round < PROCESS_ROUNDS; round++) {
      final List<Path> winners = new ArrayList<>();
      for (int racer = 0; racer < 2; racer++) {
        final Path won = directory.resolve("won-" + round + "-" + racer);
        if (Files.exists(won)) {
          winners.add(won);
        }
      }
      assertEquals(1, winners.size(), "round " + round + ": " + winners + output(0) + output(1));
      assertContent(modelOf(round), directory.resolve("round" + round), Files.readString(winners.getFirst()));
    }
  }

  private Process startRacer(final int racer) throws IOException {
    return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
        "--enable-preview", "--enable-native-access=ALL-UNNAMED", "--add-modules=jdk.incubator.vector",
        "--add-exports=java.base/jdk.internal.ref=ALL-UNNAMED", "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED", "-Dsirix.allocator.maxSize=64M", "-cp", System.getProperty(
            "java.class.path"),
        Racer.class.getName(), directory.toString(), Integer.toString(racer))
                                                                             .redirectErrorStream(true)
                                                                             .redirectOutput(
                                                                                 directory.resolve("output-" + racer)
                                                                                          .toFile())
                                                                             .start();
  }

  private String output(final int racer) throws IOException {
    return "\n--- racer " + racer + ":\n" + Files.readString(directory.resolve("output-" + racer));
  }

  private static Model modelOf(final int round) {
    return round % 2 == 0
        ? Model.JSON
        : Model.XML;
  }

  /** One of two processes that create the same names at the same time. */
  public static final class Racer {
    public static void main(final String[] arguments) throws IOException {
      final Path directory = Path.of(arguments[0]);
      final int racer = Integer.parseInt(arguments[1]);
      for (int round = 0; round < PROCESS_ROUNDS; round++) {
        final Path location = Files.createDirectories(directory.resolve("round" + round));
        Files.createFile(directory.resolve("ready-" + round + "-" + racer));
        final Path other = directory.resolve("ready-" + round + "-" + (1 - racer));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Files.exists(other)) {
          if (System.nanoTime() > deadline) {
            throw new IllegalStateException("the other racer did not reach round " + round);
          }
          Thread.onSpinWait();
        }
        final String winner = race(modelOf(round), location, "racer" + racer);
        if (winner != null) {
          Files.writeString(directory.resolve("won-" + round + "-" + racer), winner);
        }
      }
    }
  }

  /** The content if this caller created the database, or {@code null} if it was refused. */
  private static @Nullable String race(final Model model, final Path location, final String content) {
    try {
      model.create(location, content);
      return content;
    } catch (final DocumentException refused) {
      return null;
    }
  }

  private static void assertContent(final Model model, final Path location, final String content) {
    try (OpenDocument document = model.open(location.resolve(NAME))) {
      assertEquals(model.text(content), document.read(1));
    }
  }

  private static Set<String> resources(final Path database) throws IOException {
    try (var paths = Files.list(database.resolve("resources"))) {
      return paths.map(path -> path.getFileName().toString()).collect(Collectors.toSet());
    }
  }

  /** Every file below {@code root} with its size and the time of its last change. */
  private static Map<String, String> files(final Path root) throws IOException {
    final Map<String, String> files = new TreeMap<>();
    try (var paths = Files.walk(root)) {
      for (final Path path : paths.toList()) {
        final var attributes = Files.readAttributes(path, BasicFileAttributes.class);
        files.put(root.relativize(path).toString(), attributes.size() + " " + attributes.lastModifiedTime());
      }
    }
    return files;
  }
}
