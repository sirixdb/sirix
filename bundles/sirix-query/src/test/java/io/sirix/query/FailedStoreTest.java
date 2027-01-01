/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query;

import com.google.gson.stream.JsonReader;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.node.XmlDBNode;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.index.IndexType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlStoreOptions;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-406: a store or load into an existing database that fails, or whose process ends in the middle,
 * leaves no resource behind and no name taken.
 */
@Verifies("TXN-406")
final class FailedStoreTest {

  private static final ArrayObject NO_OPTIONS = new ArrayObject(new QNm[0], new Sequence[0]);

  /** Long enough for a store with {@link #INTERMEDIATE} to commit several times while it reads it. */
  private static final String MANY = "1,".repeat(64);

  /** After so many nodes an import commits an intermediate revision. */
  private static final int INTERMEDIATE = 8;

  @TempDir
  Path directory;

  /** Every way to add JSON to the database {@code db}: one named resource, or several under automatic names. */
  private enum JsonCall {
    STORE(true), STORE_WITH_INDEX(true), STORE_SEVERAL(false), LOAD(true), LOAD_SEVERAL(false), IMPORT(true),
    ADD(true), ADD_TEXT(false), ADD_FILE(false), ADD_ALL(false), ADD_ALL_FROM_URIS(false);

    private final boolean named;

    JsonCall(final boolean named) {
      this.named = named;
    }
  }

  /** Every way to add XML to the database {@code db}. */
  private enum XmlCall {
    LOAD(true), LOAD_SEVERAL(false), IMPORT(true), ADD(true), ADD_ONE(false), ADD_ALL(false);

    private final boolean named;

    XmlCall(final boolean named) {
      this.named = named;
    }
  }

  private BasicJsonDBStore jsonStore(final StorageType storage) {
    return BasicJsonDBStore.newBuilder()
                           .location(directory)
                           .storageType(storage)
                           .numberOfNodesBeforeAutoCommit(INTERMEDIATE)
                           .build();
  }

  private BasicXmlDBStore xmlStore() {
    return BasicXmlDBStore.newBuilder()
                          .location(directory)
                          .numberOfNodesBeforeAutoCommit(INTERMEDIATE)
                          .build();
  }

  private static void query(final BasicJsonDBStore store, final String text) {
    // Closing the context or the chain would close the store.
    new Query(SirixCompileChain.createWithJsonStore(store), text).evaluate(
        SirixQueryContext.createWithJsonStore(store));
  }

  private Path file(final String name, final String content) {
    try {
      return Files.writeString(directory.resolve(name), content);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Runs one call; of several inputs only the last one is {@code content}. */
  private void call(final JsonCall call, final BasicJsonDBStore store, final String content) throws IOException {
    final JsonDBCollection collection = store.lookup("db");
    final String fine = file("fine.json", "[1]").toUri().toString();
    final String uri = file("content.json", content).toUri().toString();
    switch (call) {
      case STORE -> query(store, "jn:store('db','new','" + content + "')");
      case STORE_WITH_INDEX -> query(store, "jn:store('db','new','" + content + "',{\"nameIndexes\":[\"a\"]})");
      case STORE_SEVERAL -> query(store, "jn:store('db',(),('[1]','" + content + "'))");
      case LOAD -> query(store, "jn:load('db','new','" + uri + "')");
      case LOAD_SEVERAL -> query(store, "jn:load('db',(),('" + fine + "','" + uri + "'))");
      case IMPORT -> collection.importResource("new", json(content), NO_OPTIONS);
      case ADD -> collection.add("new", json(content), NO_OPTIONS);
      case ADD_TEXT -> collection.add(content);
      case ADD_FILE -> collection.add(directory.resolve("content.json"));
      case ADD_ALL -> collection.addAll(List.of(json("[1]"), json(content)), NO_OPTIONS);
      case ADD_ALL_FROM_URIS -> collection.addAllFromUris(List.of(fine, uri), NO_OPTIONS);
    }
  }

  private void call(final XmlCall call, final BasicXmlDBStore store, final String content) {
    final XmlDBCollection collection = store.lookup("db");
    final String fine = file("fine.xml", "<a/>").toUri().toString();
    final String uri = file("content.xml", content).toUri().toString();
    switch (call) {
      case LOAD -> xmlQuery(store, "xn:load('db','new','" + uri + "')");
      case LOAD_SEVERAL -> xmlQuery(store, "xn:load('db',(),('" + fine + "','" + uri + "'))");
      case IMPORT -> collection.importResource("new", new DocumentParser(content), null, null);
      case ADD -> collection.add("new", new DocumentParser(content));
      case ADD_ONE -> collection.add(new DocumentParser(content));
      case ADD_ALL -> collection.addAll(List.of(new DocumentParser("<a/>"), new DocumentParser(content)));
    }
  }

  private static void xmlQuery(final BasicXmlDBStore store, final String text) {
    // Closing the context or the chain would close the store.
    new Query(SirixCompileChain.createWithNodeStore(store), text).evaluate(
        SirixQueryContext.createWithNodeStore(store));
  }

  private static JsonReader json(final String content) {
    return new JsonReader(new StringReader(content));
  }

  /** The resources of a database and how many revisions each has. */
  private static Map<String, Integer> resources(final Database<? extends ResourceSession<?, ?>> database) {
    final Map<String, Integer> revisions = new TreeMap<>();
    for (final Path resource : database.listResources()) {
      final String name = resource.getFileName().toString();
      revisions.put(name, database.beginResourceSession(name).getMostRecentRevisionNumber());
    }
    return revisions;
  }

  /** What a cold open of the database finds, which has first to resolve what an interrupted call left. */
  private static Map<String, Integer> reopened(final Path database, final boolean json) {
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> opened = json
        ? Databases.openJsonDatabase(database)
        : Databases.openXmlDatabase(database)) {
      return resources(opened);
    }
  }

  /** No directory of any kind is left of the failed call, the internal ones included. */
  private static List<String> directories(final Path database) {
    try (final Stream<Path> entries = Files.list(database.resolve("resources"))) {
      return entries.map(entry -> entry.getFileName().toString()).sorted().toList();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @ParameterizedTest
  @EnumSource(JsonCall.class)
  void malformedJsonLeavesNothingBehind(final JsonCall call) throws IOException {
    jsonLeavesNothingBehind(call, StorageType.FILE_CHANNEL);
  }

  @ParameterizedTest
  @EnumSource(JsonCall.class)
  void malformedJsonLeavesNothingBehindInMemory(final JsonCall call) throws IOException {
    jsonLeavesNothingBehind(call, StorageType.IN_MEMORY);
  }

  /** The name is free, and was free before; or it belonged to a resource that has been dropped. */
  private void jsonLeavesNothingBehind(final JsonCall call, final StorageType storage) throws IOException {
    final Path database = directory.resolve("db");
    for (final boolean usedBefore : new boolean[] {false, true}) {
      try (final BasicJsonDBStore store = jsonStore(storage)) {
        final JsonDBCollection collection = store.create("db", "kept", "[7]");
        if (usedBefore) {
          call(call, store, "[" + MANY + "2]");
          for (final String used : resources(collection.getDatabase()).keySet()) {
            if (!used.equals("kept")) {
              query(store, "jn:drop-resource('db','" + used + "')");
            }
          }
        }
        final Map<String, Integer> before = resources(collection.getDatabase());
        final List<String> files = directories(database);
        assertEquals(List.of("kept"), List.copyOf(before.keySet()));

        assertThrows(Exception.class, () -> call(call, store, "[" + MANY + "{\"a\":"));

        assertEquals(before, resources(collection.getDatabase()));
        assertEquals(files, directories(database));
        assertEquals(1, collection.getDocumentCount());

        call(call, store, "[" + MANY + "3]");
        final Map<String, Integer> after = resources(collection.getDatabase());
        final String written = call.named
            ? "new"
            : List.copyOf(after.keySet()).getLast();
        assertEquals(!call.named && call.name().contains("ALL") || call.name().contains("SEVERAL")
            ? 3
            : 2, after.size(), after.toString());
        query(store, "if (jn:doc('db','" + written + "')[64] eq 3) then () else 1 idiv 0");
        store.drop("db");
      }
    }
  }

  @ParameterizedTest
  @EnumSource(XmlCall.class)
  void malformedXmlLeavesNothingBehind(final XmlCall call) {
    final Path database = directory.resolve("db");
    final String start = "<r>" + "<b/>".repeat(64);
    for (final boolean usedBefore : new boolean[] {false, true}) {
      try (final BasicXmlDBStore store = xmlStore()) {
        final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
        if (usedBefore) {
          call(call, store, start + "</r>");
          for (final String used : resources(collection.getDatabase()).keySet()) {
            if (!used.equals("kept")) {
              xmlQuery(store, "xn:drop-resource('db','" + used + "')");
            }
          }
        }
        final Map<String, Integer> before = resources(collection.getDatabase());
        final List<String> files = directories(database);
        assertEquals(List.of("kept"), List.copyOf(before.keySet()));

        try {
          call(call, store, start + "<c>");
        } catch (final QueryException reported) {
          // A call that returns null instead is judged by what it leaves.
        }

        assertEquals(before, resources(collection.getDatabase()));
        assertEquals(files, directories(database));
        assertEquals(1, collection.getDocumentCount());

        call(call, store, start + "<last/></r>");
        final Map<String, Integer> after = resources(collection.getDatabase());
        assertEquals(call.name().contains("ALL") || call.name().contains("SEVERAL")
            ? 3
            : 2, after.size(), after.toString());
        final String written = call.named
            ? "new"
            : List.copyOf(after.keySet()).getLast();
        xmlQuery(store, "if (xn:doc('db','" + written + "')//last) then () else 1 idiv 0");
        store.drop("db");
      }
    }
  }

  /** Refuses whoever may not create a resource, or not change one, and notes the names asked for. */
  private record Refusing(boolean create, boolean write, List<String> asked) implements MutationAuthorizer {
    @Override
    public void authorizeWrite(final String databaseName, final String resourceName) {
      decide(databaseName, resourceName, write);
    }

    @Override
    public void authorizeDelete(final String databaseName) {
      throw new SecurityException("refused");
    }

    @Override
    public void authorizeCreate(final String databaseName, final @Nullable String resourceName) {
      decide(databaseName, resourceName, create);
    }

    private void decide(final String databaseName, final @Nullable String resourceName, final boolean refused) {
      assertEquals("db", databaseName);
      asked.add(String.valueOf(resourceName));
      if (refused) {
        throw new SecurityException("refused");
      }
    }
  }

  /**
   * The disk fails while the content of a store is made durable. Nothing is stored, whatever reached the
   * disk, so that is what the caller is told, and not that the outcome of a commit is unknown.
   */
  @Test
  void contentThatCannotBeMadeDurableIsReportedAsNotStored() throws IOException {
    final Path location = directory.toRealPath();
    try (ForceFaults faults = ForceFaults.install(location.resolve("db"));
        BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(location).build()) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      // The resource exists by the time its content is read, so the barrier is one of the content.
      final Reader content = new Interrupted("[" + MANY + "2]", () -> faults.arm(1, ForceFaults.Loss.KEPT));
      final SirixIOException failure = assertThrows(SirixIOException.class,
          () -> collection.importResource("new", new JsonReader(content), NO_OPTIONS));
      assertTrue(faults.fired());
      assertEquals("Nothing was stored in database 'db': the content could not be made durable.",
          failure.getMessage());
      assertNull(CommitOutcomeUnknownException.findIn(failure.getCause()));
      assertInstanceOf(CommitOutcomeUnknownException.class, failure.getSuppressed()[0]);
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
      collection.importResource("new", json("[1]"), NO_OPTIONS);
      assertEquals(Map.of("kept", 1, "new", 1), resources(collection.getDatabase()));
    }
  }

  private static String automatic(final List<String> asked) {
    assertTrue(asked.getFirst().matches("resource[0-9]+"), asked.toString());
    return asked.getFirst();
  }

  /** Who may not create a resource stores nothing, in whatever way, and is asked for the name it would have. */
  @ParameterizedTest
  @EnumSource(JsonCall.class)
  void whoMayNotCreateStoresNoJson(final JsonCall call) {
    final List<String> asked = new ArrayList<>();
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL)) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      assertThrows(Exception.class,
          () -> MutationAuthorization.where(new Refusing(true, false, asked)).call(() -> {
            call(call, store, "[1]");
            return null;
          }));
      assertEquals(call.named
          ? List.of("new")
          : List.of(automatic(asked)), asked);
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
      assertEquals(List.of("kept"), directories(directory.resolve("db")));
    }
  }

  @ParameterizedTest
  @EnumSource(XmlCall.class)
  void whoMayNotCreateStoresNoXml(final XmlCall call) {
    final List<String> asked = new ArrayList<>();
    try (final BasicXmlDBStore store = xmlStore()) {
      final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
      assertThrows(RuntimeException.class,
          () -> MutationAuthorization.where(new Refusing(true, false, asked)).run(() -> call(call, store, "<a/>")));
      assertEquals(call.named
          ? List.of("new")
          : List.of(automatic(asked)), asked);
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
      assertEquals(List.of("kept"), directories(directory.resolve("db")));
    }
  }

  /** To import into a resource that exists is to change it: the right to create one is not enough. */
  @Test
  void whoMayOnlyCreateImportsIntoNoResourceThatExists() {
    final List<String> asked = new ArrayList<>();
    final Refusing authorizer = new Refusing(false, true, asked);
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL)) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      assertThrows(SecurityException.class, () -> MutationAuthorization.where(authorizer)
                                                                       .run(() -> collection.importResource("kept",
                                                                           json("[1]"), NO_OPTIONS)));
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
      store.drop("db");
    }
    try (final BasicXmlDBStore store = xmlStore()) {
      final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
      assertThrows(SecurityException.class, () -> MutationAuthorization.where(authorizer)
                                                                       .run(() -> collection.importResource("kept",
                                                                           new DocumentParser("<a/>"), null, null)));
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
    }
    assertEquals(List.of("kept", "kept"), asked);
  }

  /** A content constructed by the query, which {@code xn:store} reads while it writes. */
  @ParameterizedTest
  @ValueSource(strings = {"xn:store('db','new',document{<a/>,<b/>})", "xn:store('db',(),(<a/>,document{<a/>,<b/>}))"})
  void anXmlStoreThatFailsLeavesNothingBehind(final String store) {
    try (final BasicXmlDBStore stores = xmlStore()) {
      final XmlDBCollection collection = stores.create("db", "kept", new DocumentParser("<k/>"));
      assertThrows(QueryException.class, () -> xmlQuery(stores, store));
      assertEquals(Map.of("kept", 1), resources(collection.getDatabase()));
      assertEquals(List.of("kept"), directories(directory.resolve("db")));
      xmlQuery(stores, store.replace(",<b/>", ""));
      assertEquals(store.contains("'new'")
          ? 2
          : 3, collection.getDocumentCount());
    }
  }

  /** A taken name is not written to: the resource keeps content, revisions and settings. */
  @Test
  void aStoreUnderATakenNameChangesNothing() {
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL)) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      final Map<String, Integer> before = resources(collection.getDatabase());
      assertThrows(QueryException.class, () -> query(store, "jn:store('db','kept','[1')"));
      assertEquals(before, resources(collection.getDatabase()));
      query(store, "if (jn:doc('db','kept')[0] eq 7) then () else 1 idiv 0");
    }
  }

  /** An import into a resource that exists is one transaction: no part of a long input is committed. */
  @Test
  void aFailedImportIntoAnExistingResourceIsRolledBack() {
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL);
        final BasicXmlDBStore xml = BasicXmlDBStore.newBuilder()
                                                   .location(directory.resolve("xml"))
                                                   .numberOfNodesBeforeAutoCommit(INTERMEDIATE)
                                                   .build()) {
      final JsonDBCollection collection = store.create("db", "empty", (String) null, NO_OPTIONS);
      final Map<String, Integer> before = resources(collection.getDatabase());
      assertThrows(Exception.class, () -> collection.importResource("empty", json("[" + MANY + "{"), NO_OPTIONS));
      assertEquals(before, resources(collection.getDatabase()));
      collection.importResource("empty", json("[" + MANY + "3]"), NO_OPTIONS);
      assertEquals(before.get("empty") + 1, resources(collection.getDatabase()).get("empty"));

      final XmlDBCollection documents = xml.create("db", "first", new DocumentParser("<k/>"));
      documents.getDatabase()
               .createResource(ResourceConfiguration.newBuilder("empty").build());
      final Map<String, Integer> emptied = resources(documents.getDatabase());
      final String start = "<r>" + "<b/>".repeat(64);
      assertThrows(DocumentException.class,
          () -> documents.importResource("empty", new DocumentParser(start + "<c>"), null, null));
      assertEquals(emptied, resources(documents.getDatabase()));
      documents.importResource("empty", new DocumentParser(start + "</r>"), null, null);
      assertEquals(emptied.get("empty") + 1, resources(documents.getDatabase()).get("empty"));
    }
  }

  /** Hands out its text and calls back once, when half of it is read. */
  private static final class Interrupted extends Reader {
    private final StringReader text;
    private final Runnable middle;
    private int left;

    private Interrupted(final String text, final Runnable middle) {
      this.text = new StringReader(text);
      this.middle = middle;
      left = text.length() / 2;
    }

    @Override
    public int read(final char[] buffer, final int offset, final int length) throws IOException {
      if (left-- == 0) {
        middle.run();
      }
      return text.read(buffer, offset, Math.min(1, length));
    }

    @Override
    public void close() {
      text.close();
    }
  }

  /** The files as they are at this moment, which is what a process that ends now leaves. */
  private Path image(final String name) {
    final Path source = directory.resolve("db");
    final Path target = directory.resolve(name).resolve("db");
    try (final Stream<Path> tree = Files.walk(source)) {
      for (final Path path : tree.toList()) {
        final Path copy = target.resolve(source.relativize(path));
        Files.createDirectories(copy.getParent());
        if (!Files.isDirectory(copy)) {
          Files.copy(path, copy);
        }
      }
      return target;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * The process ends while the content is written, after intermediate commits. Meanwhile nobody sees a
   * resource of the call, and afterwards the database opens as it was before it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aProcessThatEndsInTheMiddleLeavesNothingBehind(final boolean several) {
    final List<Path> images = new ArrayList<>();
    final String many = "[" + MANY + "4]";
    final Map<String, Integer> written;
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL)) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      final Consumer<String> middle = name -> {
        assertEquals(1, collection.getDocumentCount());
        assertFalse(collection.getDatabase().existsResource("new"));
        images.add(image(name));
      };
      if (several) {
        collection.addAll(List.of(new JsonReader(new Interrupted(many, () -> middle.accept("first"))),
            new JsonReader(new Interrupted(many, () -> middle.accept("second")))), NO_OPTIONS);
      } else {
        collection.importResource("new", new JsonReader(new Interrupted(many, () -> middle.accept("only"))),
            NO_OPTIONS);
      }
      written = resources(collection.getDatabase());
    }
    assertEquals(several
        ? 2
        : 1, images.size());
    assertEquals(several
        ? 3
        : 2, written.size());
    assertEquals(written, reopened(directory.resolve("db"), true));
    for (final Path image : images) {
      assertEquals(Map.of("kept", 1), reopened(image, true), image.toString());
      assertEquals(List.of("kept"), directories(image));
      try (final BasicJsonDBStore store =
          BasicJsonDBStore.newBuilder().location(image.getParent()).storageType(StorageType.FILE_CHANNEL).build()) {
        query(store, "jn:store('db','new','[5]')");
        assertEquals(Map.of("kept", 1, "new", 1), resources(store.lookup("db").getDatabase()));
        query(store, "if (jn:doc('db','new')[0] eq 5) then () else 1 idiv 0");
      }
    }
  }

  @Test
  void aProcessThatEndsInTheMiddleOfAnXmlStoreLeavesNothingBehind() {
    final List<Path> images = new ArrayList<>();
    try (final BasicXmlDBStore store = xmlStore()) {
      final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
      final NodeSubtreeParser interrupted = handler -> {
        handler.begin();
        handler.beginFragment();
        handler.startDocument();
        handler.startElement(new QNm("r"));
        for (int i = 0; i < 64; i++) {
          handler.startElement(new QNm("b"));
          handler.endElement(new QNm("b"));
        }
        assertEquals(images.size() + 1, collection.getDocumentCount());
        images.add(image("image" + images.size()));
        handler.endElement(new QNm("r"));
        handler.endDocument();
        handler.endFragment();
        handler.end();
      };
      collection.importResource("new", interrupted, null, null);
      collection.addAll(List.of(new DocumentParser("<a/>"), interrupted));
      assertEquals(4, collection.getDocumentCount());
    }
    assertTrue(reopened(directory.resolve("db"), false).get("new") > 1, "a long import commits in between");
    assertEquals(Map.of("kept", 1), reopened(images.get(0), false));
    assertEquals(List.of("kept", "new"), List.copyOf(reopened(images.get(1), false).keySet()));
    assertEquals(List.of("kept", "new"), directories(images.get(1)));
  }

  /** An added document is answered on its last top-level node, with the writer of its resource. */
  @Test
  void anAddedXmlDocumentIsAnsweredOnItsLastTopLevelNode() {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
      for (final String name : new String[] {"added", null, "added"}) {
        final DocumentParser content = new DocumentParser("<!--c--><r><a/></r><?last i?>");
        final XmlDBNode added = name == null
            ? collection.add(content)
            : collection.add(name, content);
        assertEquals("last", added.getName().stringValue());
        assertTrue(added.getTrx() instanceof XmlNodeTrx);
        added.getTrx().close();
        if (name != null) {
          collection.remove(collection.getDatabase().getResourceID(name));
        }
      }
      // Into a resource that exists without a root element, and into the one a replacement has reserved.
      final Database<XmlResourceSession> database = collection.getDatabase();
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("empty").build()));
      try (ResourceReplacement replacement = database.beginResourceReplacement("kept")) {
        for (final String name : List.of("empty", replacement.stagedResourceName())) {
          final XmlDBNode added = collection.add(name, new DocumentParser("<!--c--><r><a/></r><?last i?>"));
          assertEquals("last", added.getName().stringValue());
          added.getTrx().close();
        }
      }
    }
  }

  /** What the call asks for is complete when the resource appears: intermediate revisions, indexes, the message. */
  @Test
  void aStoredResourceIsCompleteAndUsable() {
    final Instant timestamp = Instant.parse("2020-01-01T00:00:00Z");
    try (final BasicJsonDBStore store = jsonStore(StorageType.FILE_CHANNEL)) {
      final JsonDBCollection collection = store.create("db", "kept", "[7]");
      query(store, "jn:store('db','new','[{\"a\":1}," + MANY + "3]',{\"nameIndexes\":[\"a\"]})");
      final JsonResourceSession session = collection.getDatabase().beginResourceSession("new");
      final int head = session.getMostRecentRevisionNumber();
      final JsonIndexController indexes = session.getRtxIndexController(head);
      assertEquals(1, indexes.getIndexes().getNrOfIndexDefsWithType(IndexType.NAME));
      assertEquals("new", session.getResourceConfig().getName());
      query(store, "insert json 9 into jn:doc('db','new') at position 0");
      assertEquals(head + 1, session.getMostRecentRevisionNumber());
      assertEquals("added", collection.add("added", json("[1]"), NO_OPTIONS).getResourceSession().getResourceConfig().getName());
    }
    try (final BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory.resolve("documents")).build()) {
      final XmlDBCollection collection = store.create("db", "kept", new DocumentParser("<k/>"));
      final var database = collection.getDatabase();
      collection.addAll(List.of(new DocumentParser("<a/>"), new DocumentParser("<b/>")),
          XmlStoreOptions.ofCommit("bulk", timestamp));
      for (final Path resource : database.listResources()) {
        final String name = resource.getFileName().toString();
        if (!name.equals("kept")) {
          final var credentials = database.beginResourceSession(name).getHistory().getFirst();
          assertEquals("bulk", credentials.getCommitMessage().orElse(null), name);
          assertEquals(timestamp, credentials.getRevisionTimestamp(), name);
        }
      }
      assertEquals("one", collection.add("one", new DocumentParser("<one/>")).getTrx().getResourceSession().getResourceConfig().getName());
    }
  }
}
