package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Stream;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.exception.SirixIOException;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.spec.Verifies;
import java.util.concurrent.atomic.AtomicReference;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.settings.VersioningType;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

class XmlCollectionQueryRegressionTest {
  /** Commits of one lookup each, so a reader per commit shows as growth and not as an offset. */
  private static final int COMMITS = 100;

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void batchLoadPreservesExistingDocuments(final VersioningType versioning) throws Exception {
    final Path first = Files.writeString(directory.resolve("first.xml"), "<value>first</value>");
    final Path second = Files.writeString(directory.resolve("second.xml"), "<value>second</value>");
    try (final BasicXmlDBStore store = openStore(versioning);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      final XmlDBCollection collection = store.create("collection", new DocumentParser("<value>seed</value>"));
      new Query(chain, "xn:load('collection',(),('" + first.toUri() + "','" + second.toUri() + "'))").evaluate(context);
      assertEquals(3, collection.getDocumentCount());
      assertEquals("seed", value(chain, context, "resource1", ""));
      assertEquals("first", value(chain, context, "resource2", ""));
      assertEquals("second", value(chain, context, "resource3", ""));
      for (final String name : new String[] {"resource2", "resource3"}) {
        assertEquals(versioning,
            collection.getDatabase().beginResourceSession(name).getResourceConfig().versioningType);
      }
    }
    try (final BasicXmlDBStore store = openStore(versioning);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      assertEquals(3, store.lookup("collection").getDocumentCount());
      assertEquals("seed", value(chain, context, "resource1", ""));
      assertEquals("first", value(chain, context, "resource2", ""));
      assertEquals("second", value(chain, context, "resource3", ""));
    }
  }

  @Test
  void batchLoadCreatesMissingCollection() throws Exception {
    final Path first = Files.writeString(directory.resolve("first.xml"), "<value>first</value>");
    final Path second = Files.writeString(directory.resolve("second.xml"), "<value>second</value>");
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, "xn:load('collection',(),('" + first.toUri() + "','" + second.toUri() + "'))").evaluate(context);
      assertEquals(2, store.lookup("collection").getDocumentCount());
      assertEquals("first", value(chain, context, "resource1", ""));
      assertEquals("second", value(chain, context, "resource2", ""));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedBatchLoadPreservesSeedAfterReopen(final boolean malformed) throws Exception {
    final Path invalid = malformed
        ? Files.writeString(directory.resolve("malformed.xml"), "<value>")
        : directory.resolve("missing.xml");
    final Path valid = Files.writeString(directory.resolve("valid.xml"), "<value>valid</value>");
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      store.create("collection", new DocumentParser("<value>seed</value>"));
      final Query load =
          new Query(chain, "xn:load('collection',(),('" + invalid.toUri() + "','" + valid.toUri() + "'))");
      assertThrows(QueryException.class, () -> load.evaluate(context));
    }
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      assertTrue(store.lookup("collection").getDocumentCount() >= 1);
      assertEquals("seed", value(chain, context, "resource1", ""));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void addedResourceHistorySurvivesXqueryUpdate(final VersioningType versioning) {
    try (final BasicXmlDBStore store = openStore(versioning);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      final XmlDBCollection collection = store.create("collection");
      assertNotNull(collection.add("tree", new DocumentParser("<value>one</value>")));
      final Instant timestamp;
      try (final var trx = collection.getDatabase().beginResourceSession("tree").beginNodeReadOnlyTrx(1)) {
        timestamp = trx.getRevisionTimestamp();
      }
      new Query(chain, "replace value of node xn:doc('collection','tree')/value/text() with 'two'").evaluate(context);
      assertEquals("two", value(chain, context, "tree", ""));
      assertEquals("one", value(chain, context, "tree", ",1"));
      assertEquals("one", collection.getDocument("tree", timestamp).getValue().stringValue());
      new Query(chain, "replace value of node xn:doc('collection','tree')/value/text() with 'three'").evaluate(context);
      assertEquals("three", value(chain, context, "tree", ""));
      assertEquals("two", value(chain, context, "tree", ",2"));
      assertEquals("one", value(chain, context, "tree", ",1"));
      assertEquals("one", collection.getDocument("tree", timestamp).getValue().stringValue());
    }
  }

  /** VER-202: timestamp lookup selects the last commit at or before the requested instant. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timestampLookupSelectsTheFloorAndKeepsTheSharedSession(final boolean beforeFirst) {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection collection = store.create("collection");
      final XmlDBNode first =
          collection.add("tree", new DocumentParser("<value>one</value>"), null, Instant.parse("2001-01-01T00:00:00Z"));
      first.getTrx().close();
      final XmlResourceSession session = collection.getDatabase().beginResourceSession("tree");
      try (final var writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        writer.setValue("two");
        writer.commit(null, Instant.parse("2003-01-01T00:00:00Z"));
      }
      final int baseline = session.activeTrxCount();
      final Instant time = Instant.parse(beforeFirst
          ? "2000-01-01T00:00:00Z"
          : "2002-12-01T00:00:00Z");
      final XmlDBNode result = collection.getDocument("tree", time);
      if (beforeFirst) {
        assertNull(result, "there was no committed document yet");
      } else {
        assertEquals("one", result.getValue().stringValue(), "the nearer future commit must not leak backwards");
        assertEquals(1, result.getTrx().getRevisionNumber());
      }
      assertEquals(baseline + (beforeFirst
          ? 0
          : 1), session.activeTrxCount(), "only a returned document may retain its lookup transaction");
      assertFalse(session.isClosed(), "a lookup must keep the collection's shared session usable");
      assertEquals("two", collection.getDocument("tree").getValue().stringValue());
    }
  }

  /**
   * A failed write into a resource releases its session and evicts both historical caches. A failed
   * lookup is not one: QRY-801 leaves the session and the cached documents, as FailedLookupTest
   * shows.
   */
  @ParameterizedTest
  @ValueSource(strings = {"writer-open", "parser"})
  void failedWritesReleaseReadersAndAllowAFreshHistoricalRead(final String operation) {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection original = store.create("collection", new DocumentParser("<value>seed</value>"));
      final Database<XmlResourceSession> database = original.getDatabase();
      @SuppressWarnings("unchecked")
      final Database<XmlResourceSession> boundary = mock(Database.class, delegatesTo(database));
      final XmlDBCollection collection = new XmlDBCollectionImpl("collection", boundary);
      final XmlDBNode revision = collection.getDocument("resource1", 1);
      final Instant timestamp = revision.getTrx().getRevisionTimestamp();
      final XmlDBNode timed = collection.getDocument("resource1", timestamp);
      final XmlResourceSession session = database.beginResourceSession("resource1");
      final XmlResourceSession failingSession = mock(XmlResourceSession.class, delegatesTo(session));
      doReturn(failingSession).when(boundary).beginResourceSession("resource1");
      switch (operation) {
        case "writer-open" -> {
          final IllegalStateException unavailable = new IllegalStateException("writer unavailable");
          doThrow(unavailable).when(failingSession)
                              .beginNodeTrx(anyInt(), eq(AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
          assertSame(unavailable, assertThrows(IllegalStateException.class,
              () -> collection.importResource("resource1", new DocumentParser("<value>new</value>"), null, null)));
        }
        case "parser" -> assertThrows(DocumentException.class, () -> collection.importResource("resource1", handler -> {
          throw new DocumentException("invalid document");
        }, null, null));
        default -> throw new AssertionError(operation);
      }
      assertTrue(session.isClosed(), "failed writes release their resource session");
      assertTrue(revision.getTrx().isClosed());
      assertTrue(timed.getTrx().isClosed());
      doReturn(database.beginResourceSession("resource1")).when(boundary).beginResourceSession("resource1");
      assertEquals("seed", collection.getDocument("resource1", 1).getValue().stringValue());
      assertEquals("seed", collection.getDocument("resource1", timestamp).getValue().stringValue());
    }
  }

  /**
   * QRY-801: a resolver that refuses (a REST snapshot whose pin is gone) propagates its refusal and
   * leaves the session it was asked about to the database handle that owns it, open and usable for
   * every borrower - the reader of another selection that holds a transaction on it, and the one that
   * holds the session itself without yet having begun a transaction.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "documents, false", "documents, true"})
  void aRefusingResolverKeepsTheBorrowedResourceSessionUsable(final String selection, final boolean inUse) {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final Database<XmlResourceSession> database =
          store.create("collection", new DocumentParser("<value>seed</value>")).getDatabase();
      final XmlResourceSession session = database.beginResourceSession("resource1");
      final IllegalStateException refusal = new IllegalStateException("pin is gone");
      final XmlDBCollection collection = new XmlDBCollectionImpl("collection", database,
          BasicXmlDBStore.newBuilder().resourceOptions(), resourceSession -> {
            throw refusal;
          });
      assertEquals(0, session.activeTrxCount(), "the premise: nothing reads through the session yet");
      final XmlDBNode explicit = inUse
          ? collection.getDocument("resource1", 1)
          : null;
      final RuntimeException thrown = assertThrows(RuntimeException.class, selection.equals("document")
          ? () -> collection.getDocument("resource1")
          : collection::getDocuments);
      assertSame(refusal, thrown);
      if (inUse) {
        assertEquals("seed", explicit.getValue().stringValue(), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the refusal retains no reader of its own");
      } else {
        assertEquals(0, session.activeTrxCount(), "the refusal retains no reader of its own");
      }
      assertBorrowedSessionIsUsable(database, session);
      assertEquals("seed", collection.getDocument("resource1", 1).getValue().stringValue());
    }
  }

  /**
   * QRY-801: a resolved empty revision 0 answers no document and leaves the session opened for that
   * answer open and usable, for the reader of another selection that holds a transaction on it and
   * for a borrower that holds the session alone.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "documents, false", "documents, true"})
  void anEmptyRevisionKeepsTheBorrowedResourceSessionUsable(final String selection, final boolean inUse) {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection seed = store.create("collection");
      seed.add("resource1", new DocumentParser("<value>seed</value>")).getTrx().close();
      final Database<XmlResourceSession> database = seed.getDatabase();
      final XmlDBCollection collection = new XmlDBCollectionImpl("collection", database,
          BasicXmlDBStore.newBuilder().resourceOptions(), resourceSession -> 0);
      final XmlResourceSession session = database.beginResourceSession("resource1");
      assertEquals(0, session.activeTrxCount(), "the premise: nothing reads through the session yet");
      final XmlDBNode explicit = inUse
          ? collection.getDocument("resource1", 1)
          : null;
      assertEquals(inUse
          ? 1
          : 0, session.activeTrxCount());

      assertNull(selection.equals("document")
          ? collection.getDocument("resource1")
          : firstDocumentOf(collection), "the empty revision held no document");

      if (inUse) {
        assertEquals("seed", explicit.getValue().stringValue(), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the empty answer retains no reader of its own");
      } else {
        assertEquals(0, session.activeTrxCount(), "the empty answer retains no reader of its own");
      }
      assertBorrowedSessionIsUsable(database, session);
      assertEquals("seed", collection.getDocument("resource1", 1).getValue().stringValue());
    }
  }

  /** Borrowed timestamp lookups retain a reader only when they return a document. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timestampFailuresReleaseOnlyTheirAcquiredReader(final boolean afterAcquisition) {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection original = store.create("collection", new DocumentParser("<value>seed</value>"));
      final Database<XmlResourceSession> database = original.getDatabase();
      final XmlResourceSession session = database.beginResourceSession("resource1");
      final int baseline = session.activeTrxCount();
      final XmlResourceSession failing = mock(XmlResourceSession.class, delegatesTo(session));
      @SuppressWarnings("unchecked")
      final Database<XmlResourceSession> boundary = mock(Database.class, delegatesTo(database));
      doReturn(failing).when(boundary).beginResourceSession("resource1");
      final Instant time = Instant.parse("2100-01-01T00:00:00Z");
      final SirixIOException failure = new SirixIOException("timestamp reader unavailable");
      final AtomicReference<XmlNodeReadOnlyTrx> acquired = new AtomicReference<>();
      final Answer<Object> open = call -> {
        if (!afterAcquisition) {
          throw failure;
        }
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1);
        acquired.set(reader);
        final XmlNodeReadOnlyTrx view = mock(XmlNodeReadOnlyTrx.class, delegatesTo(reader));
        doThrow(failure).when(view).getNodeKey();
        return view;
      };
      doAnswer(open).when(failing).beginNodeReadOnlyTrx(time);
      doAnswer(open).when(failing).beginNodeReadOnlyTrx(anyInt());
      final XmlDBCollection collection = new XmlDBCollectionImpl("collection", boundary);
      assertSame(failure, assertThrows(SirixIOException.class, () -> collection.getDocument("resource1", time)));
      assertEquals(baseline, session.activeTrxCount(), "no unreturned document may retain a reader");
      assertFalse(session.isClosed(), "a timestamp lookup borrows the collection's session");
      if (afterAcquisition) {
        assertTrue(acquired.get().isClosed());
      }
      doReturn(session).when(boundary).beginResourceSession("resource1");
      final XmlDBNode result = collection.getDocument("resource1", time);
      assertEquals("seed", result.getValue().stringValue());
      assertEquals(baseline + 1, session.activeTrxCount(), "only the returned document owns a reader");
      result.getTrx().close();
    }
  }

  /**
   * QRY-910: a point after the last commit selects the revision current at the lookup. Its document
   * is reused only while it answers the point and its reader is open.
   */
  @Test
  @Verifies("QRY-910")
  void aTimestampLookupFollowsLaterCommits() {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection collection = store.create("collection", new DocumentParser("<value>seed</value>"));
      final Instant later = Instant.parse("2100-01-01T00:00:00Z");
      final XmlDBNode first = collection.getDocument("resource1", later);
      final Instant firstCommit = first.getTrx().getRevisionTimestamp();
      assertSame(first, collection.getDocument("resource1", later), "nothing was committed in between");
      assertSame(first, collection.getDocument("./resource1", later), "another spelling of the same name");

      final XmlResourceSession session = collection.getDatabase().beginResourceSession("resource1");
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.setValue("changed");
        writer.commit();
      }
      assertEquals("changed", collection.getDocument("resource1", later).getValue().stringValue());
      assertEquals("seed", first.getValue().stringValue(), "a document handed out before keeps its revision");
      final XmlDBNode old = collection.getDocument("resource1", firstCommit);
      assertEquals("seed", old.getValue().stringValue());

      old.getTrx().close();
      final XmlDBNode reopened = collection.getDocument("resource1", firstCommit);
      assertEquals("seed", reopened.getValue().stringValue(), "a closed reader is not handed out again");

      final int revision = reopened.getTrx().getRevisionNumber();
      assertSame(reopened, collection.getDocument("resource1", revision), "one document for one revision");
      reopened.getTrx().close();
      final XmlDBNode byNumber = collection.getDocument("resource1", revision);
      assertFalse(byNumber.getTrx().isClosed(), "a lookup by the revision number hands out no closed reader either");
      assertEquals("seed", byNumber.getValue().stringValue());
    }
  }

  /**
   * QRY-910: a point in time selects a revision, so a lookup by a point costs exactly what a lookup
   * by that revision number costs - one reader for every revision that is really read, and none for a
   * point that selects a revision already read.
   */
  @Test
  @Verifies("QRY-910")
  void aLookupByTimeCostsTheReadersOfALookupByRevisionNumber() {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection byTime = store.create("by-time", new DocumentParser("<value>seed</value>"));
      final XmlDBCollection byNumber = store.create("by-number", new DocumentParser("<value>seed</value>"));
      final Instant later = Instant.parse("2100-01-01T00:00:00Z");
      for (int revision = 1; revision <= COMMITS; revision++) {
        assertNotNull(byTime.getDocument("resource1", later));
        assertNotNull(byNumber.getDocument("resource1", revision));
        commitValue(byTime, revision);
        commitValue(byNumber, revision);
      }
      final XmlResourceSession timed = byTime.getDatabase().beginResourceSession("resource1");
      final XmlResourceSession numbered = byNumber.getDatabase().beginResourceSession("resource1");
      assertEquals(numbered.activeTrxCount(), timed.activeTrxCount(), "open node transactions");
      assertEquals(storageReaders(numbered), storageReaders(timed), "open storage readers");

      assertNotNull(byTime.getDocument("resource1", later));
      final int transactions = timed.activeTrxCount();
      final int storageReaders = storageReaders(timed);
      for (int second = 1; second <= COMMITS; second++) {
        assertNotNull(byTime.getDocument("resource1", later.plusSeconds(second)));
      }
      assertEquals(transactions, timed.activeTrxCount(), "another point of the same revision opens no reader");
      assertEquals(storageReaders, storageReaders(timed), "another point of the same revision opens no reader");
    }
  }

  /** Commits one changed value through the collection's own resource session. */
  private static void commitValue(final XmlDBCollection collection, final int number) {
    final XmlResourceSession session = collection.getDatabase().beginResourceSession("resource1");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setValue("value" + number);
      writer.commit();
    }
  }

  private static int storageReaders(final XmlResourceSession session) {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  /** Removing by the public document ID releases the same readers as a named drop. */
  @Test
  void removalByIdReleasesHistoricalReadersAndFreesTheName() {
    try (final BasicXmlDBStore store = openStore(VersioningType.SLIDING_SNAPSHOT)) {
      final XmlDBCollection collection = store.create("collection", new DocumentParser("<value>old</value>"));
      final XmlDBNode revision = collection.getDocument("resource1", 1);
      final Instant timestamp = revision.getTrx().getRevisionTimestamp();
      final XmlDBNode timed = collection.getDocument("resource1", timestamp);
      final long id = collection.getDatabase().beginResourceSession("resource1").getResourceConfig().getID();
      collection.remove(id);
      assertEquals(0, collection.getDocumentCount());
      assertTrue(revision.getTrx().isClosed());
      assertTrue(timed.getTrx().isClosed());
      collection.add("resource1", new DocumentParser("<value>new</value>")).getTrx().close();
      assertEquals("new", collection.getDocument("resource1", 1).getValue().stringValue());
      assertEquals("new",
          collection.getDocument("resource1", Instant.parse("2100-01-01T00:00:00Z")).getValue().stringValue());
    }
  }

  /**
   * The session a borrower holds is still the database's session for the resource and still reads the
   * committed document through a transaction begun after the lookup read nothing through it.
   */
  private static void assertBorrowedSessionIsUsable(final Database<XmlResourceSession> database,
      final XmlResourceSession session) {
    assertFalse(session.isClosed(), "the session the lookup borrowed stays open");
    assertSame(session, database.beginResourceSession("resource1"), "and stays the database's session");
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
      assertTrue(reader.moveToFirstChild(), "the document's root element");
      assertEquals("value", reader.getName().getLocalName(), "the seed's root element");
      assertTrue(reader.moveToFirstChild(), "the root element's text");
      assertEquals("seed", reader.getValue(), "the borrowed session still reads the document");
    }
  }

  /** The collection's first document, from a stream this test owns and closes. */
  private static XmlDBNode firstDocumentOf(final XmlDBCollection collection) {
    try (final Stream<XmlDBNode> documents = collection.getDocuments()) {
      return documents.next();
    }
  }

  private BasicXmlDBStore openStore(final VersioningType versioning) {
    return BasicXmlDBStore.newBuilder().location(directory).versioningType(versioning).build();
  }

  private static String value(final SirixCompileChain chain, final SirixQueryContext context, final String resource,
      final String revision) {
    return ((Atomic) new Query(chain, "string(xn:doc('collection','" + resource + "'" + revision + "))").evaluate(
        context)).stringValue();
  }
}
