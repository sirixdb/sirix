package io.sirix.query;

import com.google.gson.stream.JsonReader;
import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Object;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.query.compiler.expression.VectorizedPipelineExpr;
import io.sirix.query.compiler.optimizer.VectorizedRoutingStage;
import io.sirix.query.compiler.optimizer.stats.HistogramCollector;
import io.sirix.query.compiler.optimizer.stats.SirixStatisticsProvider;
import io.sirix.query.compiler.vectorized.ColumnType;
import io.sirix.query.compiler.vectorized.ComparisonOperator;
import io.sirix.query.compiler.vectorized.VectorizedPredicate;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBCollectionImpl;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * QRY-804 when a call fails after it opened a reader, and for the code that borrows a session: the
 * readers opened so far are closed, a second thread's readers and the session are not.
 */
final class ReaderOwnershipFailureTest {

  /** More than one call, so a leak shows as growth and not as a constant offset. */
  private static final int CALLS = 3;

  @TempDir
  Path directory;

  /** A resource {@code db/r} with three revisions; the node {@code x} is changed in each. */
  private BasicJsonDBStore threeRevisions(final boolean nodeHistory) throws Exception {
    final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).storeNodeHistory(nodeHistory).build();
    try (final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      TemporalReaderFixture.run(chain, context, "jn:store('db','r','{\"x\":1,\"age\":7,\"price\":[5]}')");
      TemporalReaderFixture.run(chain, context, "replace json value of jn:doc('db','r').x with 2");
      TemporalReaderFixture.run(chain, context, "replace json value of jn:doc('db','r').x with 3");
    } catch (final Exception failure) {
      store.close();
      throw failure;
    }
    return store;
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:valid-at('t','rows',VALID)", "jn:open-bitemporal('t','rows',TX,VALID)",
      "for $c in jn:open-bitemporal('t','rows',TX,VALID) let $g := $c.g group by $g order by $g"
          + " return {\"g\":$g,\"n\":count($c)}"})
  @Verifies("QRY-804")
  void anOpenerThatFailsAfterOpeningClosesItsDocument(final String call) throws Exception {
    TemporalReaderFixture.create(directory);
    final String query = call.replace("TX", TemporalReaderFixture.TX).replace("VALID", TemporalReaderFixture.VALID);
    try (final var store = TemporalReaderFixture.store(directory)) {
      final JsonDBCollection real = store.lookup("t");
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(real));
      doAnswer(open -> unreadable(real)).when(collection).getDocument(anyString());
      doAnswer(open -> unreadable(real)).when(collection).getDocument(anyString(), any(Instant.class));
      final JsonDBStore observed = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observed).lookup("t");
      try (final var context = SirixQueryContext.createWithJsonStore(observed);
          final var chain = SirixCompileChain.createWithJsonStore(observed);
          final var readers = new OpenReaders(real.getDatabase().beginResourceSession("rows"), 1)) {
        for (int i = 0; i < CALLS; i++) {
          final RuntimeException failure =
              assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context, query));
          assertTrue(failure.toString().contains("unreadable indexes"), failure::toString);
        }
        readers.assertUnchanged(call);
      }
    }
  }

  /**
   * The document of revision 1 over its own reader, whose indexes cannot be read. Its cursor is a
   * plain transaction, not the proxy a collection of this module hands out: both are released.
   */
  private static JsonDBItem unreadable(final JsonDBCollection collection) {
    final JsonResourceSession real = collection.getDatabase().beginResourceSession("rows");
    final JsonResourceSession session = mock(JsonResourceSession.class, delegatesTo(real));
    doThrow(new IllegalStateException("unreadable indexes")).when(session).getRtxIndexController(anyInt());
    final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(real.beginNodeReadOnlyTrx(1)));
    doReturn(session).when(reader).getResourceSession();
    assertTrue(reader.moveToFirstChild());
    return (JsonDBItem) new JsonItemFactory().getSequence(reader, collection);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-804")
  void anItemHistoryThatCannotOpenARevisionClosesTheOthers(final boolean nodeHistory) throws Exception {
    try (final var store = threeRevisions(nodeHistory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r");
      final JsonDBItem node = (JsonDBItem) new Query(chain, "jn:doc('db','r').x").evaluate(context);
      final JsonResourceSession failing = mock(JsonResourceSession.class, delegatesTo(session));
      doThrow(new IllegalStateException("revision 1 cannot be read")).when(failing).beginNodeReadOnlyTrx(1);
      final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(node.getTrx()));
      doReturn(failing).when(cursor).getResourceSession();
      final Sequence item = new JsonItemFactory().getSequence(cursor, node.getCollection());
      context.bind(new QNm("item"), item);
      final String history = "declare variable $item external; sdb:item-history($item)";
      assertEquals("3", TemporalReaderFixture.run(chain, context, "count(sdb:item-history(jn:doc('db','r').x))"));

      try (final var readers = new OpenReaders(session, 3)) {
        for (int call = 0; call < CALLS; call++) {
          assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context, history));
        }
        readers.assertUnchanged("sdb:item-history that cannot open revision 1");
      }
    }
  }

  @Test
  @Verifies("QRY-804")
  void aRevisionRangeThatFailsKeepsAnotherThreadsReaders() throws Exception {
    try (final var store = threeRevisions(true)) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final JsonResourceSession session = database.beginResourceSession("r");
      final JsonResourceSession failing = mock(JsonResourceSession.class, delegatesTo(session));
      doThrow(new IllegalStateException("revision 3 cannot be read")).when(failing).beginNodeReadOnlyTrx(3);
      final JsonDBCollection collection = collectionOver(store, database, failing);
      final Instant first;
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
        first = reader.getRevisionTimestamp();
      }

      for (int opened = 1; opened <= 2; opened++) {
        try (final var readers = new OpenReaders(session, opened)) {
          assertThrows(IllegalStateException.class,
              () -> collection.openRevisions("r", first, Instant.now().plusSeconds(60)));
          readers.assertUnchanged("a range that fails at revision 3, beside a reader of revision " + opened);
        }
      }
    }
  }

  /**
   * Each reader closes and then reports an error: the next one is closed all the same, and the caller
   * learns why the range failed.
   */
  @Test
  @Verifies("QRY-804")
  void aRevisionRangeClosesEveryReaderAlthoughAClosingFails() throws Exception {
    try (final var store = threeRevisions(true)) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final JsonResourceSession session = database.beginResourceSession("r");
      final JsonDBCollection collection = collectionOver(store, database, reportingOnClose(session, 3, 0));
      final Instant first;
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
        first = reader.getRevisionTimestamp();
      }

      try (final var readers = new OpenReaders(session, 1)) {
        final var failure = assertThrows(IllegalStateException.class,
            () -> collection.openRevisions("r", first, Instant.now().plusSeconds(60)));
        assertEquals("revision 3 cannot be read", failure.getMessage());
        assertEquals(List.of("the close reports an error", "the close reports an error"),
            Stream.of(failure.getSuppressed()).map(Throwable::getMessage).toList(), "one error of each open reader");
        readers.assertUnchanged("a range whose readers report an error when they are closed");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("QRY-804")
  void anItemHistoryClosesEveryReaderAlthoughAClosingFails(final boolean nodeHistory) throws Exception {
    try (final var store = threeRevisions(nodeHistory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r");
      final JsonDBItem node = (JsonDBItem) new Query(chain, "jn:doc('db','r').x").evaluate(context);
      // The first reader only looks up the revisions; it is closed before the history opens the others.
      context.bind(new QNm("item"), over(node, reportingOnClose(session, 1, 1)));

      try (final var readers = new OpenReaders(session, 3)) {
        final RuntimeException failure = assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain,
            context, "declare variable $item external; sdb:item-history($item)"));
        Throwable cause = failure;
        while (cause.getCause() != null) {
          cause = cause.getCause();
        }
        assertEquals("revision 1 cannot be read", cause.getMessage());
        readers.assertUnchanged("a history whose readers report an error when they are closed");
      }
    }
  }

  /**
   * The caller is interrupted while its tasks open the revisions. The interrupt stays visible to it,
   * and no reader a task opened meanwhile is left.
   */
  @Test
  @Verifies("QRY-804")
  void anInterruptedItemHistoryClosesEveryReader() throws Exception {
    try (final var store = threeRevisions(true);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r");
      final JsonDBItem node = (JsonDBItem) new Query(chain, "jn:doc('db','r').x").evaluate(context);
      final Thread caller = Thread.currentThread();
      final AtomicBoolean first = new AtomicBoolean(true);
      final JsonResourceSession interrupting = mock(JsonResourceSession.class, delegatesTo(session));
      doAnswer(begin -> {
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(begin.<Integer>getArgument(0));
        if (Thread.currentThread() != caller && first.compareAndSet(true, false)) {
          caller.interrupt();
          while (caller.isInterrupted()) {
            Thread.onSpinWait(); // until the caller has noticed, so that it does not find the task finished
          }
        }
        return reader;
      }).when(interrupting).beginNodeReadOnlyTrx(anyInt());
      context.bind(new QNm("item"), over(node, interrupting));

      try (final var readers = new OpenReaders(session, 3)) {
        final RuntimeException failure;
        final boolean interrupted;
        try {
          failure = assertThrows(RuntimeException.class, () -> TemporalReaderFixture.run(chain, context,
              "declare variable $item external; sdb:item-history($item)"));
        } finally {
          interrupted = Thread.interrupted();
        }
        assertInstanceOf(InterruptedException.class, failure.getCause());
        assertTrue(interrupted, "the caller still sees that it was interrupted");
        readers.assertUnchanged("an interrupted history");
      }
    }
  }

  /**
   * {@code session}, on which {@code unreadable} cannot be opened and every reader after the first
   * {@code silent} ones reports an error once it is closed.
   */
  private static JsonResourceSession reportingOnClose(final JsonResourceSession session, final int unreadable,
      final int silent) {
    final JsonResourceSession failing = mock(JsonResourceSession.class, delegatesTo(session));
    final AtomicInteger opens = new AtomicInteger();
    doAnswer(begin -> {
      final int revision = begin.getArgument(0);
      if (revision == unreadable) {
        throw new IllegalStateException("revision " + revision + " cannot be read");
      }
      final JsonNodeReadOnlyTrx opened = session.beginNodeReadOnlyTrx(revision);
      if (opens.getAndIncrement() < silent) {
        return opened;
      }
      final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(opened));
      doAnswer(close -> {
        opened.close();
        throw new IllegalStateException("the close reports an error");
      }).when(reader).close();
      return reader;
    }).when(failing).beginNodeReadOnlyTrx(anyInt());
    return failing;
  }

  /** The node of {@code item} as an item that reads through {@code session}. */
  private static Sequence over(final JsonDBItem item, final JsonResourceSession session) {
    final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(item.getTrx()));
    doReturn(session).when(cursor).getResourceSession();
    return new JsonItemFactory().getSequence(cursor, item.getCollection());
  }

  /**
   * The node is read in revision 2, so each function has another revision to open. The node
   * {@code age} was never changed: its last revision is not the last one that holds it.
   */
  @ParameterizedTest
  @CsvSource({"jn:first,x,1,true", "jn:first,x,1,false", "jn:previous,x,1,true", "jn:previous,x,1,false",
      "jn:next,x,3,true", "jn:next,x,3,false", "jn:last,x,3,true", "jn:last,x,3,false", "jn:first-existing,x,1,true",
      "jn:first-existing,x,1,false", "jn:last-existing,x,3,true", "jn:last-existing,x,3,false",
      "jn:last-existing,age,7,true"})
  @Verifies("QRY-804")
  void aTemporalStepHandsOutItsReaderOrClosesIt(final String function, final String field, final String value,
      final boolean nodeHistory) throws Exception {
    try (final var store = threeRevisions(nodeHistory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r");
      final JsonDBItem node = (JsonDBItem) new Query(chain, "jn:doc('db','r',2)." + field).evaluate(context);
      final JsonResourceSession unreadable = mock(JsonResourceSession.class, delegatesTo(session));
      doAnswer(begin -> {
        final JsonNodeReadOnlyTrx reader =
            mock(JsonNodeReadOnlyTrx.class, delegatesTo(session.beginNodeReadOnlyTrx(begin.<Integer>getArgument(0))));
        doThrow(new IllegalStateException("unreadable node")).when(reader).moveTo(anyLong());
        return reader;
      }).when(unreadable).beginNodeReadOnlyTrx(anyInt());
      final String step = "declare variable $item external; " + function + "($item)";

      try (final var readers = new OpenReaders(session, 2)) {
        context.bind(new QNm("item"), node);
        for (int call = 1; call <= CALLS; call++) {
          assertEquals(value, TemporalReaderFixture.run(chain, context, step));
          readers.assertOnlyHandedOut(call, function);
        }
        readers.recount();
        context.bind(new QNm("item"), over(node, unreadable));
        for (int call = 0; call < CALLS; call++) {
          final var failure =
              assertThrows(IllegalStateException.class, () -> TemporalReaderFixture.run(chain, context, step));
          assertEquals("unreadable node", failure.getMessage());
        }
        readers.assertUnchanged(function + " on a node that cannot be read");
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static JsonDBCollection collectionOver(final JsonDBStore store, final Database<JsonResourceSession> database,
      final JsonResourceSession session) {
    final Database<JsonResourceSession> observed = mock(Database.class, delegatesTo(database));
    doReturn(session).when(observed).beginResourceSession("r");
    return new JsonDBCollectionImpl("db", observed, store);
  }

  @Test
  @Verifies("QRY-804")
  void anImportClosesOnlyTheReaderItOpened() throws Exception {
    try (final var store = threeRevisions(true)) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final Object defaults = new ArrayObject(new QNm[0], new Sequence[0]);
      for (final boolean named : new boolean[] {true, false}) {
        final OpenReaders[] readers = new OpenReaders[1];
        final Database<JsonResourceSession> observed = observingFirstRead(database, readers);
        final JsonDBCollection collection = new JsonDBCollectionImpl("db", observed, store);
        final JsonReader json = JsonShredder.createStringReader("{\"y\":1}");
        if (named) {
          collection.importResource("imported", json, defaults);
        } else {
          collection.addAll(List.of(json), defaults);
        }
        assertNotNull(readers[0], "the import opened its reader");
        try (final OpenReaders other = readers[0]) {
          other.assertUnchanged(named
              ? "importResource"
              : "addAll");
        }
      }
    }
  }

  /**
   * A second thread reads the imported revision just before the import opens its own reader of it.
   */
  @SuppressWarnings("unchecked")
  private static Database<JsonResourceSession> observingFirstRead(final Database<JsonResourceSession> database,
      final OpenReaders[] readers) {
    final Database<JsonResourceSession> observed = mock(Database.class, delegatesTo(database));
    doAnswer(begin -> {
      final JsonResourceSession session = database.beginResourceSession(begin.getArgument(0));
      final JsonResourceSession watched = mock(JsonResourceSession.class, delegatesTo(session));
      doAnswer(read -> {
        readers[0] = new OpenReaders(session, session.getMostRecentRevisionNumber());
        return session.beginNodeReadOnlyTrx();
      }).when(watched).beginNodeReadOnlyTrx();
      return watched;
    }).when(observed).beginResourceSession(anyString());
    return observed;
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"an evaluation that fails,STRING,7,-1", "no matching row,INT64,8,0", "one matching row,INT64,7,1"})
  @Verifies("QRY-804")
  void aVectorizedPipelineClosesTheReaderItDoesNotHandOut(final String name, final ColumnType type, final long constant,
      final int rows) throws Exception {
    try (final var store = threeRevisions(true); final var context = SirixQueryContext.createWithJsonStore(store)) {
      // A string comparison with a number fails once the first batch is filtered.
      final Expr pipeline = new VectorizedPipelineExpr(
          Map.of("databaseName", "db", "resourceName", "r", VectorizedRoutingStage.VECTORIZED_PREDICATES,
              List.of(new VectorizedPredicate("age", ComparisonOperator.EQ, constant, type)),
              VectorizedRoutingStage.VECTORIZED_ROUTE, "columnar"));
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final JsonResourceSession session = database.beginResourceSession("r");
      final JsonDBItem earlier = store.lookup("db").getDocument("r");
      try (final var readers = new OpenReaders(session, 3)) {
        for (int call = 0; call < CALLS; call++) {
          if (rows < 0) {
            assertThrows(RuntimeException.class, () -> pipeline.evaluate(context, null));
          } else {
            assertEquals(rows, count(pipeline.evaluate(context, null)));
          }
        }
        readers.assertOnlyHandedOut(rows > 0
            ? CALLS
            : 0, name);
        assertSame(session, database.beginResourceSession("r"));
        assertTrue(earlier.getTrx().moveToDocumentRoot(), "an earlier document is still readable");
      }
    }
  }

  private static int count(final Sequence sequence) {
    if (sequence == null) {
      return 0;
    }
    int count = 0;
    try (final Iter iterator = sequence.iterate()) {
      for (Item item = iterator.next(); item != null; item = iterator.next()) {
        count++;
      }
    }
    return count;
  }

  @ParameterizedTest
  @CsvSource({"price,-1,true", "absent,-1,false", "price,2,true", "price,99,false"})
  @Verifies("QRY-804")
  void collectingAHistogramLeavesTheBorrowedSessionOpen(final String field, final int revision, final boolean found)
      throws Exception {
    try (final var store = threeRevisions(true);
        final var readers = new OpenReaders(store.lookup("db").getDatabase().beginResourceSession("r"), 3)) {
      final HistogramCollector collector = new HistogramCollector(store);
      // The session's own pool holds at most one idle storage reader for path summaries, and the
      // first call may take or leave it; from then on every call must leave the counts alone.
      collector.collect("db", "r", field, 10, 4, revision);
      readers.recount();
      for (int call = 0; call < CALLS; call++) {
        final var histogram = collector.collect("db", "r", field, 10, 4, revision);
        if (found) {
          assertNotNull(histogram);
        } else {
          assertNull(histogram);
        }
      }
      readers.assertUnchanged("a histogram of " + field + " at revision " + revision);
    }
  }

  @Test
  @Verifies("QRY-804")
  void plannerStatisticsLeaveTheBorrowedSessionOpen() throws Exception {
    try (final var store = threeRevisions(true);
        final var readers = new OpenReaders(store.lookup("db").getDatabase().beginResourceSession("r"), 3)) {
      final var provider = new SirixStatisticsProvider(store);
      final long nodes = provider.getTotalNodeCount("db", "r", -1);
      assertTrue(nodes > 0);
      provider.clearCaches();
      readers.assertUnchanged("clearing the statistics");
      assertEquals(nodes, provider.getTotalNodeCount("db", "r", -1), "the provider reads again after a clear");
      provider.close();
      readers.assertUnchanged("closing the statistics");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"$item//b", "$item/descendant-or-self::b"})
  @Verifies("QRY-804")
  void aFailingPathStepClosesItsPathSummary(final String step) throws Exception {
    try (final var store = BasicXmlDBStore.newBuilder().location(directory).build();
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, "xn:store('x','r',<a><b/></a>)").evaluate(context);
      final XmlDBNode root = store.lookup("x").getDocument("r");
      final XmlNodeReadOnlyTrx reader = root.getTrx().getResourceSession().beginNodeReadOnlyTrx(1);
      assertTrue(reader.moveToDocumentRoot() && reader.moveToFirstChild());
      final XmlNodeReadOnlyTrx failing = mock(XmlNodeReadOnlyTrx.class, delegatesTo(reader));
      doThrow(new IllegalStateException("unreadable path node key")).when(failing).getPathNodeKey();
      context.bind(new QNm("item"), new XmlDBNode(failing, root.getCollection()));
      final Query query = new Query(chain, "declare variable $item external; count(" + step + ")");

      try (final var readers = new OpenReaders(root.getTrx().getResourceSession(), 1)) {
        for (int call = 0; call < CALLS; call++) {
          final RuntimeException failure = assertThrows(RuntimeException.class, () -> query.evaluate(context));
          assertTrue(failure.toString().contains("unreadable path node key"), failure::toString);
        }
        readers.assertUnchanged(step);
      }
    }
  }
}
