package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Item;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.query.compiler.expression.VectorizedPipelineExpr;
import io.sirix.query.compiler.optimizer.VectorizedRoutingStage;
import io.sirix.query.compiler.vectorized.ColumnType;
import io.sirix.query.compiler.vectorized.ComparisonOperator;
import io.sirix.query.compiler.vectorized.VectorizedPredicate;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBCollectionImpl;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBCollectionImpl;
import io.sirix.query.node.XmlDBNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * QRY-801 for a lookup that fails to open its reader, in JSON and XML alike: it closes what it
 * opened and nothing else. A second thread's readers read on, an open writer commits its change,
 * the number of open readers is the one from before, and the next lookup answers.
 */
final class FailedLookupTest {

  private static final int CALLS = 3;
  private static final int REVISIONS = 2;
  private static final int MISSING = 99;

  /** How a collection is asked for a document of resource {@code r}. */
  enum Lookup {
    REVISION, IMPLICIT, SINGLE, SINGLE_IMPLICIT, INSTANT, SINGLE_INSTANT, ENUMERATION
  }

  /**
   * One data model's store with resource {@code r} of two revisions, valued {@code 1} and {@code 2}.
   */
  private interface Model extends AutoCloseable {

    ResourceSession<?, ?> session(String resource);

    default ResourceSession<?, ?> session() {
      return session("r");
    }

    /** Answer {@code query} as text. */
    String answer(String query) throws Exception;

    /** A writer of {@code r} that has written {@code value} and not committed it. */
    NodeTrx writerOf(int value);

    /** {@code lookup} on a collection over a session on which every reader open fails. */
    Supplier<Object> failing(Lookup lookup, Throwable failure);

    /**
     * {@code lookup} on a collection whose readers open and then cannot be read. Closing one reports
     * {@code closeFailure}, if there is one, after the reader is closed.
     */
    Supplier<Object> unreadable(Lookup lookup, RuntimeException failure, @Nullable RuntimeException closeFailure);

    /** The call that looks up {@code r}, without a revision when it is negative. */
    String documentCall(int revision);

    void addResource(String name);

    /** The document sequence of the collection as the store hands it out. */
    Supplier<Object> enumeration();

    /** The documents of {@code r}, then of {@code second}, whose reader opens fail. */
    Supplier<Object> enumerationFailingAt(String second, Throwable failure, @Nullable RuntimeException closeFailure);

    @Override
    void close();
  }

  @TempDir
  Path directory;

  private Model open(final boolean json) {
    return open(json, ImplicitRevisionResolver.MOST_RECENT);
  }

  private Model open(final boolean json, final ImplicitRevisionResolver implicitRevisions) {
    return json
        ? new Json(directory, implicitRevisions)
        : new Xml(directory, implicitRevisions);
  }

  private static final class Json implements Model {

    private final BasicJsonDBStore store;
    private final SirixQueryContext context;
    private final SirixCompileChain chain;

    private Json(final Path directory, final ImplicitRevisionResolver implicitRevisions) {
      store = BasicJsonDBStore.newBuilder()
                              .location(directory.resolve("json"))
                              .storageType(StorageType.FILE_CHANNEL)
                              .implicitRevisions(implicitRevisions)
                              .build();
      context = SirixQueryContext.createWithJsonStore(store);
      chain = SirixCompileChain.createWithJsonStore(store);
      if (store.lookup("db") == null) {
        store.create("db", "r", "{\"v\":1}").getDocument().getTrx().close();
        try (NodeTrx writer = writerOf(REVISIONS)) {
          ((JsonNodeTrx) writer).commit();
        }
      }
    }

    @Override
    public JsonResourceSession session(final String resource) {
      return store.lookup("db").getDatabase().beginResourceSession(resource);
    }

    @Override
    public String answer(final String query) throws Exception {
      return TemporalReaderFixture.run(chain, context, query);
    }

    @Override
    public NodeTrx writerOf(final int value) {
      final JsonNodeTrx writer = session("r").beginNodeTrx();
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      writer.setNumberValue(value);
      return writer;
    }

    @Override
    public Supplier<Object> failing(final Lookup lookup, final Throwable failure) {
      final JsonResourceSession session = mock(JsonResourceSession.class, delegatesTo(session("r")));
      doThrow(failure).when(session).beginNodeReadOnlyTrx(anyInt());
      doThrow(failure).when(session).beginNodeReadOnlyTrx(any(Instant.class));
      return lookup(lookup, session);
    }

    @Override
    public Supplier<Object> unreadable(final Lookup lookup, final RuntimeException failure,
        final @Nullable RuntimeException closeFailure) {
      final JsonResourceSession real = session("r");
      final JsonResourceSession session = mock(JsonResourceSession.class, delegatesTo(real));
      final Answer<Object> open = begin -> {
        final JsonNodeReadOnlyTrx reader = reportingOnClose(real.beginNodeReadOnlyTrx(1), closeFailure);
        doThrow(failure).when(reader).moveToFirstChild();
        return reader;
      };
      doAnswer(open).when(session).beginNodeReadOnlyTrx(anyInt());
      doAnswer(open).when(session).beginNodeReadOnlyTrx(any(Instant.class));
      return lookup(lookup, session);
    }

    private static JsonNodeReadOnlyTrx reportingOnClose(final JsonNodeReadOnlyTrx opened,
        final @Nullable RuntimeException closeFailure) {
      final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(opened));
      if (closeFailure != null) {
        doAnswer(close -> {
          opened.close();
          throw closeFailure;
        }).when(reader).close();
      }
      return reader;
    }

    @SuppressWarnings("unchecked")
    private Supplier<Object> lookup(final Lookup lookup, final JsonResourceSession session) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final Database<JsonResourceSession> observed = mock(Database.class, delegatesTo(database));
      doReturn(session).when(observed).beginResourceSession("r");
      final JsonDBCollection collection = new JsonDBCollectionImpl(lookup == Lookup.SINGLE_INSTANT
          ? "r"
          : "db", observed, store);
      return () -> switch (lookup) {
        case REVISION -> collection.getDocument("r", 1);
        case IMPLICIT -> collection.getDocument("r");
        case SINGLE -> collection.getDocument(1);
        case SINGLE_IMPLICIT -> collection.getDocument();
        case INSTANT -> collection.getDocument("r", Instant.now());
        case SINGLE_INSTANT -> collection.getDocument(Instant.now());
        case ENUMERATION -> collection.getDocuments();
      };
    }

    /** The store, with a collection {@code db} whose readers open and cannot read their pages. */
    @SuppressWarnings("unchecked")
    JsonDBStore storeOfUnreadablePages(final RuntimeException failure, final RuntimeException closeFailure) {
      final JsonResourceSession real = session("r");
      final JsonResourceSession session = mock(JsonResourceSession.class, delegatesTo(real));
      doAnswer(begin -> {
        final JsonNodeReadOnlyTrx reader = reportingOnClose(real.beginNodeReadOnlyTrx(1), closeFailure);
        doThrow(failure).when(reader).getStorageEngineReader();
        return reader;
      }).when(session).beginNodeReadOnlyTrx(anyInt());
      final Database<JsonResourceSession> observed =
          mock(Database.class, delegatesTo(store.lookup("db").getDatabase()));
      doReturn(session).when(observed).beginResourceSession("r");
      final JsonDBStore unreadable = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(new JsonDBCollectionImpl("db", observed, store)).when(unreadable).lookup("db");
      return unreadable;
    }

    @Override
    public String documentCall(final int revision) {
      return "jn:doc('db','r'" + (revision < 0
          ? ""
          : "," + revision) + ").v";
    }

    @Override
    public void addResource(final String name) {
      store.lookup("db").add(name, JsonShredder.createStringReader("[1]")).getTrx().close();
    }

    @Override
    public Supplier<Object> enumeration() {
      return store.lookup("db")::getDocuments;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Supplier<Object> enumerationFailingAt(final String second, final Throwable failure,
        final @Nullable RuntimeException closeFailure) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final JsonResourceSession session =
          mock(JsonResourceSession.class, delegatesTo(database.beginResourceSession(second)));
      doThrow(failure).when(session).beginNodeReadOnlyTrx(anyInt());
      final JsonResourceSession real = session("r");
      final JsonResourceSession first = mock(JsonResourceSession.class, delegatesTo(real));
      doAnswer(begin -> reportingOnClose(real.beginNodeReadOnlyTrx(1), closeFailure)).when(first)
                                                                                     .beginNodeReadOnlyTrx(anyInt());
      final Database<JsonResourceSession> observed = mock(Database.class, delegatesTo(database));
      doReturn(List.of(Path.of("r"), Path.of("r"), Path.of(second))).when(observed).listResources();
      doReturn(first).when(observed).beginResourceSession("r");
      doReturn(session).when(observed).beginResourceSession(second);
      return new JsonDBCollectionImpl("db", observed, store)::getDocuments;
    }

    @Override
    public void close() {
      chain.close();
      context.close();
      store.close();
    }
  }

  private static final class Xml implements Model {

    private final BasicXmlDBStore store;
    private final SirixQueryContext context;
    private final SirixCompileChain chain;

    private Xml(final Path directory, final ImplicitRevisionResolver implicitRevisions) {
      store = BasicXmlDBStore.newBuilder()
                             .location(directory.resolve("xml"))
                             .storageType(StorageType.FILE_CHANNEL)
                             .implicitRevisions(implicitRevisions)
                             .build();
      context = SirixQueryContext.createWithNodeStore(store);
      chain = SirixCompileChain.createWithNodeStore(store);
      if (store.lookup("db") == null) {
        store.create("db").add("r", new DocumentParser("<v>1</v>")).getTrx().close();
        try (NodeTrx writer = writerOf(REVISIONS)) {
          ((XmlNodeTrx) writer).commit();
        }
      }
    }

    @Override
    public XmlResourceSession session(final String resource) {
      return store.lookup("db").getDatabase().beginResourceSession(resource);
    }

    @Override
    public String answer(final String query) throws Exception {
      final Item item = new Query(chain, query).execute(context).evaluateToItem(context, null);
      return item.atomize().stringValue();
    }

    @Override
    public NodeTrx writerOf(final int value) {
      final XmlNodeTrx writer = session("r").beginNodeTrx();
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      writer.setValue(Integer.toString(value));
      return writer;
    }

    @Override
    public Supplier<Object> failing(final Lookup lookup, final Throwable failure) {
      return lookup(lookup, failingSession(session("r"), failure));
    }

    @Override
    public Supplier<Object> unreadable(final Lookup lookup, final RuntimeException failure,
        final @Nullable RuntimeException closeFailure) {
      final XmlResourceSession real = session("r");
      final XmlResourceSession session = mock(XmlResourceSession.class, delegatesTo(real));
      final Answer<Object> open = begin -> {
        final XmlNodeReadOnlyTrx reader = reportingOnClose(real.beginNodeReadOnlyTrx(1), closeFailure);
        doThrow(failure).when(reader).getNodeKey();
        return reader;
      };
      doAnswer(open).when(session).beginNodeReadOnlyTrx(anyInt());
      doAnswer(open).when(session).beginNodeReadOnlyTrx(any(Instant.class));
      return lookup(lookup, session);
    }

    private static XmlNodeReadOnlyTrx reportingOnClose(final XmlNodeReadOnlyTrx opened,
        final @Nullable RuntimeException closeFailure) {
      final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class, delegatesTo(opened));
      if (closeFailure != null) {
        doAnswer(close -> {
          opened.close();
          throw closeFailure;
        }).when(reader).close();
      }
      return reader;
    }

    private Supplier<Object> lookup(final Lookup lookup, final XmlResourceSession session) {
      final XmlDBCollection collection = collectionOver(store.lookup("db").getDatabase(), session);
      return () -> switch (lookup) {
        case REVISION -> collection.getDocument("r", 1);
        case IMPLICIT -> collection.getDocument("r");
        case SINGLE -> collection.getDocument(1);
        case SINGLE_IMPLICIT -> collection.getDocument();
        case INSTANT -> collection.getDocument("r", Instant.now());
        case SINGLE_INSTANT -> collection.getDocument(Instant.now());
        case ENUMERATION -> collection.getDocuments();
      };
    }

    @Override
    public String documentCall(final int revision) {
      return "xn:doc('db','r'" + (revision < 0
          ? ""
          : "," + revision) + ")";
    }

    @Override
    public void addResource(final String name) {
      store.lookup("db").add(name, new DocumentParser("<v>1</v>")).getTrx().close();
    }

    @Override
    public Supplier<Object> enumeration() {
      return store.lookup("db")::getDocuments;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Supplier<Object> enumerationFailingAt(final String second, final Throwable failure,
        final @Nullable RuntimeException closeFailure) {
      final Database<XmlResourceSession> database = store.lookup("db").getDatabase();
      final XmlResourceSession session = failingSession(database.beginResourceSession(second), failure);
      final XmlResourceSession real = session("r");
      final XmlResourceSession first = mock(XmlResourceSession.class, delegatesTo(real));
      doAnswer(begin -> reportingOnClose(real.beginNodeReadOnlyTrx(1), closeFailure)).when(first)
                                                                                     .beginNodeReadOnlyTrx(anyInt());
      final Database<XmlResourceSession> observed = mock(Database.class, delegatesTo(database));
      doReturn(List.of(Path.of("r"), Path.of("r"), Path.of(second))).when(observed).listResources();
      doReturn(first).when(observed).beginResourceSession("r");
      doReturn(session).when(observed).beginResourceSession(second);
      return new XmlDBCollectionImpl("db", observed)::getDocuments;
    }

    @Override
    public void close() {
      chain.close();
      context.close();
      store.close();
    }
  }

  private static XmlResourceSession failingSession(final XmlResourceSession real, final Throwable failure) {
    final XmlResourceSession session = mock(XmlResourceSession.class, delegatesTo(real));
    doThrow(failure).when(session).beginNodeReadOnlyTrx(anyInt());
    doThrow(failure).when(session).beginNodeReadOnlyTrx(any(Instant.class));
    return session;
  }

  @SuppressWarnings("unchecked")
  private static XmlDBCollection collectionOver(final Database<XmlResourceSession> database,
      final XmlResourceSession session) {
    final Database<XmlResourceSession> observed = mock(Database.class, delegatesTo(database));
    doReturn(session).when(observed).beginResourceSession("r");
    return new XmlDBCollectionImpl("db", observed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-801")
  void aRevisionAboveTheNewestEndsNobodyElsesWork(final boolean json) throws Exception {
    try (final Model model = open(json); final NodeTrx writer = model.writerOf(3)) {
      final ResourceSession<?, ?> session = model.session();
      assertEquals("1", model.answer(model.documentCall(1)), "the premise: an earlier query read revision 1");
      try (final var readers = new OpenReaders(session, 1)) {
        for (int call = 0; call < CALLS; call++) {
          final RuntimeException refusal =
              assertThrows(RuntimeException.class, () -> model.answer(model.documentCall(MISSING)));
          assertTrue(refusal.toString().contains("Revision must not be bigger than 2!"), refusal::toString);
        }
        readers.assertUnchanged(model.documentCall(MISSING));

        assertFalse(writer.isClosed(), "the writer of another caller stays open");
        commit(writer);
        assertEquals(3, session.getMostRecentRevisionNumber());
        assertEquals("3", model.answer(model.documentCall(-1)), "the writer's change is committed");
        assertEquals("2", model.answer(model.documentCall(2)));
        assertEquals("1", model.answer(model.documentCall(1)));
        assertSame(session, model.session(), "the database hands out the same session");
        readers.assertOtherThreadReads("later lookups");
      }
    }
  }

  private static void commit(final NodeTrx writer) {
    if (writer instanceof final JsonNodeTrx json) {
      json.commit();
    } else {
      ((XmlNodeTrx) writer).commit();
    }
  }

  @ParameterizedTest
  @EnumSource(Lookup.class)
  @Verifies("QRY-801")
  void aFaultWhileOpeningEndsNobodyElsesWork(final Lookup lookup) throws Exception {
    for (final boolean json : new boolean[] {true, false}) {
      for (final Throwable failure : new Throwable[] {new IllegalStateException("unreadable root"),
          new SirixIOException("unreadable root"), new StackOverflowError("unreadable root"),
          new SirixException(new IllegalStateException("unreadable root"))}) {
        try (final Model model = open(json); final NodeTrx writer = model.writerOf(5)) {
          final String call = (json
              ? "JSON "
              : "XML ") + lookup + " with " + failure;
          final Supplier<Object> lookupCall = model.failing(lookup, failure);
          try (final var readers = new OpenReaders(model.session(), 1)) {
            for (int i = 0; i < CALLS; i++) {
              assertSameError(json, lookup, failure, assertThrows(Throwable.class, lookupCall::get));
            }
            readers.assertUnchanged(call);
          }
          assertFalse(writer.isClosed(), call);
          commit(writer);
          assertEquals("5", model.answer(model.documentCall(-1)), call);
          assertEquals("1", model.answer(model.documentCall(1)), call);
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Lookup.class)
  @Verifies("QRY-801")
  void aFaultAfterOpeningClosesTheReader(final Lookup lookup) throws Exception {
    final IllegalStateException failure = new IllegalStateException("unreadable document");
    for (final boolean json : new boolean[] {true, false}) {
      try (final Model model = open(json)) {
        final Supplier<Object> lookupCall = model.unreadable(lookup, failure, null);
        try (final var readers = new OpenReaders(model.session(), 1)) {
          for (int call = 0; call < CALLS; call++) {
            assertSame(failure, assertThrows(IllegalStateException.class, lookupCall::get));
          }
          readers.assertUnchanged((json
              ? "JSON "
              : "XML ") + lookup);
        }
      }
    }
  }

  /**
   * The caller must learn why the lookup failed, also when the reader then reports an error on
   * closing.
   */
  @ParameterizedTest
  @EnumSource(Lookup.class)
  @Verifies("QRY-801")
  void aFailedCloseIsAttachedToTheErrorOfTheLookup(final Lookup lookup) throws Exception {
    for (final boolean json : new boolean[] {true, false}) {
      final IllegalStateException failure = new IllegalStateException("unreadable document");
      final IllegalStateException closeFailure = new IllegalStateException("failed close");
      try (final Model model = open(json)) {
        final Supplier<Object> lookupCall = model.unreadable(lookup, failure, closeFailure);
        try (final var readers = new OpenReaders(model.session(), 1)) {
          assertSame(failure, assertThrows(IllegalStateException.class, lookupCall::get));
          assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
          readers.assertUnchanged((json
              ? "JSON "
              : "XML ") + lookup);
        }
      }
    }
  }

  /**
   * The caller gets the failure itself; the calls that name no resource unwrap a checked-style one.
   */
  private static void assertSameError(final boolean json, final Lookup lookup, final Throwable failure,
      final Throwable thrown) {
    final boolean unwrapped = failure instanceof SirixException && switch (lookup) {
      case SINGLE, SINGLE_IMPLICIT, ENUMERATION -> true;
      case SINGLE_INSTANT -> !json;
      default -> false;
    };
    if (unwrapped) {
      assertInstanceOf(DocumentException.class, thrown);
      assertSame(failure.getCause(), thrown.getCause());
    } else {
      assertSame(failure, thrown);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-801")
  void interruptedLookupsLeaveTheResourceReadable(final boolean json) throws Exception {
    final long databaseId;
    try (final Model model = open(json)) {
      databaseId = model.session().getResourceConfig().getDatabaseId();
    }
    try (final Model model = open(json)) {
      final ResourceSession<?, ?> session = model.session();
      final int transactions = session.activeTrxCount();
      // More failures than a storage has shared channels.
      for (int call = 0; call < 12; call++) {
        Databases.getGlobalBufferManager().clearCachesForDatabase(databaseId);
        Thread.currentThread().interrupt();
        try {
          assertThrows(RuntimeException.class, () -> model.answer(model.documentCall(1)));
        } finally {
          assertTrue(Thread.interrupted());
        }
        assertEquals(transactions, session.activeTrxCount());
      }
      assertEquals("1", model.answer(model.documentCall(1)));
      assertEquals("2", model.answer(model.documentCall(-1)));
      assertSame(session, model.session());
    }
  }

  /**
   * A failed open of an implicitly selected revision touches no cache entry: the document cached for
   * a committed revision is immutable, still open and still correct, whichever revision the failed
   * open had resolved to.
   */
  @ParameterizedTest
  @CsvSource({"IMPLICIT,2", "SINGLE_IMPLICIT,2", "ENUMERATION,2"})
  @Verifies("QRY-801")
  void aCachedDocumentOfTheFailedRevisionIsStillServedAfterwards(final Lookup lookup, final int failed) {
    try (final var model = new Xml(directory, ImplicitRevisionResolver.MOST_RECENT)) {
      final XmlResourceSession real = model.session("r");
      final XmlResourceSession session = mock(XmlResourceSession.class, delegatesTo(real));
      final XmlDBCollection collection = collectionOver(model.store.lookup("db").getDatabase(), session);
      final XmlDBNode cached = collection.getDocument("r", failed);
      final XmlDBNode other = collection.getDocument("r", 1);
      final Instant first = other.getTrx().getRevisionTimestamp();
      final XmlDBNode timed = collection.getDocument("r", first);
      assertSame(cached, collection.getDocument("r", failed), "the premise: explicit revisions are cached");
      final int transactions = real.activeTrxCount();

      doThrow(new IllegalStateException("unreadable root")).when(session).beginNodeReadOnlyTrx(failed);
      assertThrows(IllegalStateException.class, () -> {
        switch (lookup) {
          case IMPLICIT -> collection.getDocument("r");
          case SINGLE_IMPLICIT -> collection.getDocument();
          default -> collection.getDocuments();
        }
      });
      assertSame(cached, collection.getDocument("r", failed),
          "the cached document of the failed revision is served, not read again");
      assertSame(other, collection.getDocument("r", 1), "another revision stays cached");
      assertSame(timed, collection.getDocument("r", first), "another instant stays cached");
      assertEquals("2", cached.getValue().stringValue(), "whoever holds the document still reads it");

      assertFalse(real.isClosed(), "the borrowed session stays open");
      assertFalse(cached.getTrx().isClosed(), "the cached document's reader stays open");
      assertEquals(transactions, real.activeTrxCount(), "no reader was opened or closed");
    }
  }

  @ParameterizedTest
  @CsvSource({"true,false", "false,false", "true,true", "false,true"})
  @Verifies("QRY-801")
  void aFailedEnumerationClosesTheDocumentsItHadOpened(final boolean json, final boolean refused) throws Exception {
    // An engine failure as the resolver's refusal: it must not be translated like one of the open.
    final RuntimeException failure = refused
        ? new SirixException(new IllegalStateException("the pin of the second resource is gone"))
        : new IllegalStateException("the second resource cannot be read");
    final AtomicInteger asked = new AtomicInteger();
    final AtomicBoolean refuseSecond = new AtomicBoolean();
    try (final Model model = open(json, session -> {
      if (refuseSecond.get() && asked.incrementAndGet() % 2 == 0) {
        throw failure;
      }
      return session.getMostRecentRevisionNumber();
    })) {
      model.addResource("s");
      final Supplier<Object> enumeration = refused
          ? model.enumeration()
          : model.enumerationFailingAt("s", failure, null);
      refuseSecond.set(refused);
      try (final var first = new OpenReaders(model.session("r"), 1);
          final var second = new OpenReaders(model.session("s"), 1)) {
        for (int call = 0; call < CALLS; call++) {
          assertSame(failure, assertThrows(RuntimeException.class, enumeration::get));
        }
        first.assertUnchanged("an enumeration that fails at its second resource, on r");
        second.assertUnchanged("an enumeration that fails at its second resource, on s");
      }
    }
  }

  /**
   * Both documents opened before are closed, although closing the first one already reports an error.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-801")
  void aFailedCloseKeepsNeitherTheErrorNorTheOtherDocumentsOfAnEnumeration(final boolean json) throws Exception {
    final IllegalStateException failure = new IllegalStateException("the last resource cannot be read");
    final IllegalStateException closeFailure = new IllegalStateException("failed close");
    try (final Model model = open(json)) {
      model.addResource("s");
      final Supplier<Object> enumeration = model.enumerationFailingAt("s", failure, closeFailure);
      try (final var readers = new OpenReaders(model.session("r"), 1)) {
        assertSame(failure, assertThrows(IllegalStateException.class, enumeration::get));
        assertArrayEquals(new Throwable[] {closeFailure, closeFailure}, failure.getSuppressed());
        readers.assertUnchanged("an enumeration whose documents report an error on closing");
      }
    }
  }

  @Test
  @Verifies("QRY-801")
  void aVectorizedPipelineReportsWhyItFailedWhenItsReaderAlsoFailsToClose() throws Exception {
    final IllegalStateException failure = new IllegalStateException("unreadable pages");
    final IllegalStateException closeFailure = new IllegalStateException("failed close");
    try (final var model = new Json(directory, ImplicitRevisionResolver.MOST_RECENT);
        final var context = SirixQueryContext.createWithJsonStore(model.storeOfUnreadablePages(failure, closeFailure));
        final var readers = new OpenReaders(model.session(), 1)) {
      final QueryException thrown =
          assertThrows(QueryException.class, () -> vectorizedPipelineAt(1).evaluate(context, null));
      assertTrue(thrown.getMessage().contains(failure.getMessage()), thrown::getMessage);
      assertArrayEquals(new Throwable[] {closeFailure}, thrown.getSuppressed());
      readers.assertUnchanged("a vectorized pipeline that cannot read its pages");
    }
  }

  private static VectorizedPipelineExpr vectorizedPipelineAt(final int revision) {
    return new VectorizedPipelineExpr(Map.of("databaseName", "db", "resourceName", "r", "revision", revision,
        VectorizedRoutingStage.VECTORIZED_PREDICATES,
        List.of(new VectorizedPredicate("v", ComparisonOperator.EQ, 1L, ColumnType.INT64)),
        VectorizedRoutingStage.VECTORIZED_ROUTE, "columnar"));
  }

  @Test
  @Verifies("QRY-801")
  void aVectorizedPipelineThatCannotOpenItsRevisionLeavesTheSessionOpen() throws Exception {
    try (final var model = new Json(directory, ImplicitRevisionResolver.MOST_RECENT);
        final var readers = new OpenReaders(model.session(), 1)) {
      final var pipeline = vectorizedPipelineAt(MISSING);
      for (int call = 0; call < CALLS; call++) {
        assertThrows(IllegalArgumentException.class, () -> pipeline.evaluate(model.context, null));
      }
      readers.assertUnchanged("a vectorized pipeline at a missing revision");
    }
  }
}
