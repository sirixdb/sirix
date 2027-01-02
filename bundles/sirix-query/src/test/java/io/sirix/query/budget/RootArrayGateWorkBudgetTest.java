/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import io.brackit.query.Query;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.query.scan.VectorizedRouteRefusedException;
import io.sirix.spec.Verifies;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-914: repeated shape questions reuse their revision's scope, and a live writer checks its root
 * once per mutation state. Transaction and cursor-move counts are observable work budgets; unlike
 * exact allocation measurements, these assertions also run under mutation instrumentation.
 */
@Isolated
@Verifies("TXN-914")
final class RootArrayGateWorkBudgetTest {

  private static final String[] SOURCE = {"[]"};
  /** What the sessions of this test are. The catalogue of the projections asks for the second. */
  private static final Class<?>[] SESSION = {JsonResourceSession.class, InternalResourceSession.class};
  /** To the document root, to its child and back. */
  private static final int ROOT_CHECK_MOVES = 3;
  private static final PredicateNode NUMBER = new PredicateNode.NumCmp("age", "eq", 30L);
  private static final PredicateNode NUMBERS = new PredicateNode.And(
      List.of(NUMBER, new PredicateNode.NumCmp("level", "eq", 2L), new PredicateNode.StrEq("dept", "d1")));
  @TempDir
  private Path directory;

  private BasicJsonDBStore store;
  private JsonResourceSession session;

  @BeforeEach
  void openRecords() {
    try (final BasicJsonDBStore writing = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(writing);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(writing)) {
      new Query(chain,
          """
              jn:store('db','r','[{"age":30,"level":2,"dept":"d1","tags":["x"]},{"age":31,"level":2,"dept":"d1","tags":[]}]')
              """).evaluate(
              context);
      new Query(chain, """
          let $doc := jn:doc('db','r')
          let $index := jn:create-projection-index($doc, '/[]', ('/[]/age', '/[]/dept'), ('long', 'string'))
          return {"revision": sdb:commit($doc)}
          """).evaluate(context);
    }
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    session = ((JsonDBCollection) store.lookup("db")).getDatabase().beginResourceSession("r");
  }

  @AfterEach
  void close() {
    session.close();
    store.close();
  }

  private SirixVectorizedExecutor committed() {
    return new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
  }

  @Test
  void aNewUncommittedNamedSourceIsRefusedRatherThanReportedEmpty() throws Exception {
    try (
        BasicJsonDBStore plain =
            BasicJsonDBStore.newBuilder().location(directory.resolve("fresh-source")).buildPathSummary(true).build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(plain);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(plain)) {
      new Query(chain, "jn:store('plain','r','{\"old\":[]}')").evaluate(context);
      final JsonDBCollection collection = (JsonDBCollection) plain.lookup("plain");
      try (JsonResourceSession resource = collection.getDatabase().beginResourceSession("r");
          JsonNodeTrx writer = resource.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        writer.insertObjectRecordAsFirstChild("recs", new ArrayValue());
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":4}"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        context.bind(new QNm("doc"), JsonItemFactory.INSTANCE.getSequence(writer, collection));
        SequentialPipelineStrategy.setVectorizedExecutor(null);
        assertEquals("4",
            new Query(chain, "declare variable $doc external; sum(for $r in $doc.recs[] return $r.a)").evaluate(context)
                                                                                                      .toString());
        final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(writer, 1);
        try {
          assertThrows(VectorizedRouteRefusedException.class,
              () -> executor.executeAggregate(context, new String[] {"recs", "[]"}, "sum", "a"));
        } finally {
          executor.close();
        }
        writer.rollback();
      }
    }
  }

  @Test
  void resolvedArrayComparisonsAreRefusedInEveryCompoundShape() {
    final SirixVectorizedExecutor executor = committed();
    final PredicateNode array = new PredicateNode.StrEq("tags", "x");
    try {
      for (final PredicateNode predicate : List.of(array, new PredicateNode.And(List.of(NUMBER, array)),
          new PredicateNode.Or(List.of(NUMBER, array)),
          new PredicateNode.Or(List.of(array, new PredicateNode.StrEq("tags", "y"))), new PredicateNode.Not(array))) {
        assertFalse(executor.acceptsPredicate(SOURCE, predicate), predicate::toString);
      }
    } finally {
      executor.close();
    }
  }

  @Test
  void aResourceWithoutPathSummaryStillHasItsNamedSource() throws Exception {
    try (
        BasicJsonDBStore plain = BasicJsonDBStore.newBuilder()
                                                 .location(directory.resolve("without-summary"))
                                                 .buildPathSummary(false)
                                                 .buildPathStatistics(false)
                                                 .build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(plain);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(plain)) {
      new Query(chain, "jn:store('plain','r','{\"recs\":[{\"a\":1},{\"a\":2}]}')").evaluate(context);
      try (JsonResourceSession resource =
          ((JsonDBCollection) plain.lookup("plain")).getDatabase().beginResourceSession("r")) {
        assertFalse(resource.getResourceConfig().withPathSummary);
        final SirixVectorizedExecutor executor =
            new SirixVectorizedExecutor(resource, resource.getMostRecentRevisionNumber(), 1);
        try {
          assertEquals(3L,
              ((Int64) executor.executeAggregate(context, new String[] {"recs", "[]"}, "sum", "a")).longValue());
        } finally {
          executor.close();
        }
      }
    }
  }

  @Test
  void repeatedAbsentFieldCountsReuseTheirCommittedScope() {
    final AtomicInteger opened = new AtomicInteger();
    final SirixVectorizedExecutor executor =
        new SirixVectorizedExecutor(countingTransactions(opened), session.getMostRecentRevisionNumber(), 1);
    try {
      assertEquals(61L, ((Int64) executor.executeAggregate(null, SOURCE, "sum", "age")).longValue());
      opened.set(0);
      assertEquals(0L, ((Int64) executor.executeAggregate(null, SOURCE, "count", "missing")).longValue());
      assertTrue(opened.get() > 0, "the first field count must exercise the transaction counter");
      opened.set(0);
      assertEquals(0L, ((Int64) executor.executeAggregate(null, SOURCE, "count", "missing")).longValue());
      assertEquals(0, opened.get(), "the absent field scope is known for this revision");
    } finally {
      executor.close();
    }
  }

  @Test
  void theFirstShapeQuestionLooksUpOnlyPresentFieldNames() {
    final AtomicInteger opened = new AtomicInteger();
    final List<String> names = new ArrayList<>();
    final SirixVectorizedExecutor executor =
        new SirixVectorizedExecutor(countingTransactions(opened, names), session.getMostRecentRevisionNumber(), 1);
    final PredicateNode predicate = new PredicateNode.And(List.of(NUMBER, new PredicateNode.NumCmp("level", "eq", 2L),
        new PredicateNode.StrEq("dept", "d1"), new PredicateNode.NumCmp("absent", "eq", 1L)));
    try {
      assertTrue(executor.acceptsPredicate(SOURCE, predicate));
      assertEquals(1, opened.get());
      assertEquals(List.of("age", "dept", "level"), names.stream().sorted().toList(),
          "the shared shape read looks up each present name once and leaves an absent name alone");
      assertTrue(executor.acceptsPredicate(SOURCE, predicate));
      assertEquals(1, opened.get());
      assertEquals(3, names.size(), "known shapes require no further name lookup");
    } finally {
      executor.close();
    }
  }

  @Test
  void repeatedShapeQuestionsKeepTheScopesOfBothNamedSources() throws Exception {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      writer.remove();
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("{\"scalar\":[{\"a\":1}],\"array\":[{\"a\":[1]}]}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    final AtomicInteger opened = new AtomicInteger();
    final SirixVectorizedExecutor executor =
        new SirixVectorizedExecutor(countingTransactions(opened), session.getMostRecentRevisionNumber(), 1);
    final String[] scalar = {"scalar", "[]"};
    final String[] array = {"array", "[]"};
    final PredicateNode comparison = new PredicateNode.NumCmp("a", "eq", 1L);
    try {
      assertTrue(executor.acceptsPredicate(scalar, comparison));
      assertEquals(1, opened.get());
      assertFalse(executor.acceptsPredicate(array, comparison));
      assertEquals(2, opened.get());
      opened.set(0);
      assertTrue(executor.acceptsPredicate(scalar, comparison));
      assertFalse(executor.acceptsPredicate(array, comparison));
      assertEquals(0, opened.get(), "both sources retain the revision's known field shape");
    } finally {
      executor.close();
    }
  }

  @Test
  void aCommittedRootIsReadOnceAcrossRepeatedAggregates() {
    final AtomicInteger moves = new AtomicInteger();
    final SirixVectorizedExecutor executor =
        new SirixVectorizedExecutor(countingRootMoves(moves), session.getMostRecentRevisionNumber(), 1);
    try {
      assertEquals(61L, ((Int64) executor.executeAggregate(null, SOURCE, "sum", "age")).longValue());
      assertTrue(moves.get() > 0, "the first aggregate must exercise the root-read counter");
      moves.set(0);
      assertEquals(61L, ((Int64) executor.executeAggregate(null, SOURCE, "sum", "age")).longValue());
      assertEquals(0, moves.get(), "a repeated aggregate reuses the known committed root");
    } finally {
      executor.close();
    }
  }

  @Test
  void aKnownNonArrayRootIsNotReadAgainForAnotherField() throws Exception {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      writer.remove();
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"age\":30,\"level\":2}"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    final AtomicInteger moves = new AtomicInteger();
    final SirixVectorizedExecutor executor =
        new SirixVectorizedExecutor(countingRootMoves(moves), session.getMostRecentRevisionNumber(), 1);
    try {
      assertTrue(executor.acceptsPredicate(SOURCE, NUMBER));
      assertTrue(moves.get() > 0, "the first shape question must exercise the root-read counter");
      moves.set(0);
      assertTrue(executor.acceptsPredicate(SOURCE, new PredicateNode.NumCmp("level", "eq", 2L)));
      assertEquals(0, moves.get(), "a new field question reuses the already known non-array root");
    } finally {
      executor.close();
    }
  }

  private JsonResourceSession countingRootMoves(final AtomicInteger moves) {
    return (JsonResourceSession) Proxy.newProxyInstance(JsonResourceSession.class.getClassLoader(), SESSION,
        (_, method, arguments) -> {
          try {
            final Object result = method.invoke(session, arguments);
            if (!(result instanceof JsonNodeReadOnlyTrx reader)) {
              return result;
            }
            return Proxy.newProxyInstance(JsonNodeReadOnlyTrx.class.getClassLoader(),
                new Class<?>[] {JsonNodeReadOnlyTrx.class}, (_, readMethod, readArguments) -> {
                  if (readMethod.getName().startsWith("moveTo")) {
                    moves.incrementAndGet();
                  }
                  try {
                    return readMethod.invoke(reader, readArguments);
                  } catch (final InvocationTargetException failure) {
                    throw failure.getCause();
                  }
                });
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  /**
   * TXN-914 / hot-path cost: valid trees must not allocate swallowed bounds exceptions. The JVM's
   * exception recording is the oracle; one intentional invalid access proves the counter is live.
   */
  @Test
  void validCompositePredicatesCreateNoIndexFailures() throws Exception {
    final SirixVectorizedExecutor executor = committed();
    final PredicateNode disjunction = new PredicateNode.Or(List.of(NUMBER, new PredicateNode.NumCmp("age", "eq", 31L)));
    try (Recording recording = new Recording()) {
      assertTrue(executor.acceptsPredicate(SOURCE, NUMBERS));
      assertTrue(executor.acceptsPredicate(SOURCE, disjunction));
      recording.enable("jdk.JavaExceptionThrow").withoutStackTrace();
      recording.start();
      assertTrue(executor.acceptsPredicate(SOURCE, NUMBERS));
      assertTrue(executor.acceptsPredicate(SOURCE, disjunction));
      final int[] empty = new int[0];
      assertThrows(ArrayIndexOutOfBoundsException.class, () -> assertEquals(0, empty[0]));
      recording.stop();
      final Path events = directory.resolve("predicate-exceptions.jfr");
      recording.dump(events);
      long boundsFailures = 0L;
      for (final RecordedEvent event : RecordingFile.readAllEvents(events)) {
        if (event.getEventType().getName().equals("jdk.JavaExceptionThrow")
            && event.getThread().getJavaThreadId() == Thread.currentThread().threadId()
            && (event.getClass("thrownClass").getName().equals(ArrayIndexOutOfBoundsException.class.getName())
                || event.getClass("thrownClass").getName().equals(IndexOutOfBoundsException.class.getName()))) {
          boundsFailures++;
        }
      }
      assertEquals(1L, boundsFailures, "only the intentionally invalid access may create an index failure");
    } finally {
      executor.close();
    }
  }

  @Test
  @DisplayName("TXN-914: a live writer's root is looked up once for each state")
  void theRootOfALiveWriterIsLookedUpOnceForEachState() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final AtomicInteger moves = new AtomicInteger();
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(countingMoves(writer, moves), 1);
      try {
        final int first = movesOfACall(executor, moves, 61L);
        final int repeated = movesOfACall(executor, moves, 61L);
        assertEquals(first - ROOT_CHECK_MOVES, repeated, "a repeated call moves the cursor to the root again");
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.setNumberValue(40);
        assertEquals(repeated + ROOT_CHECK_MOVES, movesOfACall(executor, moves, 71L),
            "a change of the document must have the root checked again");
        assertEquals(repeated, movesOfACall(executor, moves, 71L));
      } finally {
        executor.close();
      }
      writer.rollback();
    }
  }

  @Test
  @DisplayName("TXN-914: the first query opens one transaction for all of its fields")
  void theFirstQueryOpensOneTransactionForAllOfItsFields() {
    final PredicateNode covered = new PredicateNode.And(List.of(NUMBER, new PredicateNode.StrEq("dept", "d1")));
    // The columns are read once for all executors; what is counted here is what each of them asks.
    final SirixVectorizedExecutor earlier = committed();
    try {
      assertEquals(1L, ((Int64) earlier.executePredicateCount(null, SOURCE, covered)).longValue());
    } finally {
      earlier.close();
    }
    final PredicateNode ordered = new PredicateNode.NumCmp("level", "ge", 2L);
    final List<PredicateNode> predicates = List.of(NUMBER, covered, NUMBERS, ordered,
        new PredicateNode.And(List.of(NUMBER, ordered, new PredicateNode.StrNe("dept", "d2"))),
        new PredicateNode.Or(List.of(NUMBER, new PredicateNode.StrEq("dept", "d1"))),
        new PredicateNode.And(List.of(NUMBER, new PredicateNode.ArrayContains("tags", "x"))),
        new PredicateNode.And(List.of(NUMBER, new PredicateNode.NumCmp("level", "eq", 2L),
            new PredicateNode.StrEq("dept", "d1"), new PredicateNode.NumCmp("absent", "eq", 1L))));
    for (final PredicateNode predicate : predicates) {
      final AtomicInteger opened = new AtomicInteger();
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(countingTransactions(opened), session.getMostRecentRevisionNumber(), 1);
      try {
        assertTrue(executor.acceptsPredicate(SOURCE, predicate), predicate::toString);
        assertEquals(1, opened.get(), () -> "transactions for the shape of " + predicate);
        assertTrue(executor.acceptsPredicate(SOURCE, predicate), predicate::toString);
        assertEquals(1, opened.get(), () -> "transactions for the known shape of " + predicate);
        if (predicate == NUMBER || predicate == covered) {
          assertEquals(1L, ((Int64) executor.executePredicateCount(null, SOURCE, predicate)).longValue());
          assertEquals(1, opened.get(), () -> "transactions for the first answer of " + predicate);
        }
      } finally {
        executor.close();
      }
    }
  }

  /** The session, with the transactions and path summaries counted that the executor opens itself. */
  private JsonResourceSession countingTransactions(final AtomicInteger opened) {
    return (JsonResourceSession) Proxy.newProxyInstance(JsonResourceSession.class.getClassLoader(), SESSION,
        (_, method, arguments) -> {
          if (method.getName().equals("beginNodeReadOnlyTrx") || method.getName().equals("openPathSummary")) {
            opened.incrementAndGet();
          }
          try {
            return method.invoke(session, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  /** Count the names looked up during a shape read, besides the transaction itself. */
  private JsonResourceSession countingTransactions(final AtomicInteger opened, final List<String> names) {
    final JsonResourceSession counted = countingTransactions(opened);
    return (JsonResourceSession) Proxy.newProxyInstance(JsonResourceSession.class.getClassLoader(), SESSION,
        (_, method, arguments) -> {
          try {
            final Object result = method.invoke(counted, arguments);
            if (!(result instanceof JsonNodeReadOnlyTrx reader)) {
              return result;
            }
            return Proxy.newProxyInstance(JsonNodeReadOnlyTrx.class.getClassLoader(),
                new Class<?>[] {JsonNodeReadOnlyTrx.class}, (_, readMethod, readArguments) -> {
                  try {
                    final Object read = readMethod.invoke(reader, readArguments);
                    return read instanceof StorageEngineReader pages
                        ? recordingNames(pages, names)
                        : read;
                  } catch (final InvocationTargetException failure) {
                    throw failure.getCause();
                  }
                });
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  /** The pages of a revision, with the names recorded whose keys are looked up in its dictionary. */
  private static StorageEngineReader recordingNames(final StorageEngineReader pages, final List<String> names) {
    return (StorageEngineReader) Proxy.newProxyInstance(StorageEngineReader.class.getClassLoader(),
        new Class<?>[] {StorageEngineReader.class}, (_, method, arguments) -> {
          if (method.getName().equals("keyForName")) {
            names.add((String) arguments[0]);
          }
          try {
            return method.invoke(pages, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  private static int movesOfACall(final SirixVectorizedExecutor executor, final AtomicInteger moves, final long sum) {
    moves.set(0);
    assertEquals(sum, ((Int64) executor.executeAggregate(null, SOURCE, "sum", "age")).longValue());
    return moves.get();
  }

  /** The writer, with the moves counted that the executor asks for. */
  private static JsonNodeTrx countingMoves(final JsonNodeTrx writer, final AtomicInteger moves) {
    return (JsonNodeTrx) Proxy.newProxyInstance(JsonNodeTrx.class.getClassLoader(), new Class<?>[] {JsonNodeTrx.class},
        (_, method, arguments) -> {
          if (method.getName().startsWith("moveTo")) {
            moves.incrementAndGet();
          }
          try {
            return method.invoke(writer, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }
}
