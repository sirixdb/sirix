/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.brackit.query.atomic.Int64;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.query.scan.VectorizedRouteRefusedException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the admission checks of TXN-914 cost a repeated query over a plain array of records: the
 * shape of the source and of the compared fields is decided once for a revision, or once for a
 * state of a live writer, and asking again allocates nothing and moves no cursor. The first query
 * of a revision reads all of it with one transaction, however many fields it compares.
 *
 * <p>
 * The exact zeros are measured on {@link ZeroAllocationBudget} (CONV-306).
 */
@Isolated
final class RootArrayGateAllocationBudgetTest {

  private static final String[] SOURCE = {"[]"};
  private static final int OPERATIONS = 2_000;
  /** To the document root, to its child and back. */
  private static final int ROOT_CHECK_MOVES = 3;
  private static final PredicateNode NUMBER = new PredicateNode.NumCmp("age", "eq", 30L);
  private static final PredicateNode NUMBERS = new PredicateNode.And(
      List.of(NUMBER, new PredicateNode.NumCmp("level", "eq", 2L), new PredicateNode.StrEq("dept", "d1")));
  /** The gate refuses it, and so returns before it collects the fields of the other questions. */
  private static final PredicateNode ARRAY = new PredicateNode.And(
      List.of(NUMBER, new PredicateNode.StrEq("dept", "d1"), new PredicateNode.StrEq("tags", "x")));
  private static final PredicateNode NO_FIELD = new PredicateNode.AlwaysTrue();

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

  /** Bytes of repeated questions to the gate, the first ones left out. */
  private static long gateBytes(final SirixVectorizedExecutor executor, final PredicateNode predicate) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int i = 0; i < OPERATIONS; i++) {
      assertTrue(executor.acceptsPredicate(SOURCE, predicate));
    }
    final long before = bean.getThreadAllocatedBytes(thread);
    boolean accepted = true;
    for (int i = 0; i < OPERATIONS; i++) {
      accepted &= executor.acceptsPredicate(SOURCE, predicate);
    }
    final long bytes = bean.getThreadAllocatedBytes(thread) - before;
    assertTrue(accepted);
    return bytes;
  }

  @Test
  @DisplayName("TXN-914: the scopes of compared fields are found again without an allocation")
  void askingForTheShapeOfAComparedFieldAgainAllocatesNothing() throws Exception {
    final SirixVectorizedExecutor executor = committed();
    try {
      assertFalse(executor.acceptsPredicate(SOURCE, ARRAY), "fixture: the last compared field holds an array");
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the shape check of three compared fields",
          OPERATIONS, 3, (operations, plantedObjects) -> {
            long refused = 0;
            for (int i = 0; i < operations; i++) {
              if (!executor.acceptsPredicate(SOURCE, ARRAY)) {
                refused++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return refused;
          });
      assertEquals(gateBytes(executor, NO_FIELD), gateBytes(executor, NUMBER),
          "a scalar comparison costs the gate no byte more than a predicate without a field");
    } finally {
      executor.close();
    }
  }

  @Test
  @DisplayName("TXN-914: a live writer's root is checked again without an allocation")
  void askingForTheRootOfALiveWriterAgainAllocatesNothing() throws Exception {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(writer, 1);
      try {
        // A live writer leaves predicates to the document, so the check of the root is the whole call.
        assertNull(executor.executePredicateCount(null, SOURCE, NUMBERS));
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the check of a live writer's root", OPERATIONS,
            3, (operations, plantedObjects) -> {
              long left = 0;
              for (int i = 0; i < operations; i++) {
                if (executor.executePredicateCount(null, SOURCE, NUMBERS) == null) {
                  left++;
                }
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return left;
            });
        final VectorizedRouteRefusedException refusal = assertThrows(VectorizedRouteRefusedException.class,
            () -> executor.executeAggregate(null, SOURCE, "sum", "tags"));
        assertSame(refusal, assertThrows(VectorizedRouteRefusedException.class,
            () -> executor.executeAggregate(null, SOURCE, "sum", "tags")), "a refusal is built for each query");
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the refusal of a live writer's comparisons",
            OPERATIONS, 3, (operations, plantedObjects) -> {
              long refused = 0;
              for (int i = 0; i < operations; i++) {
                if (!executor.acceptsPredicate(SOURCE, NUMBERS)) {
                  refused++;
                }
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return refused;
            });
      } finally {
        executor.close();
      }
      writer.rollback();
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
    return (JsonResourceSession) Proxy.newProxyInstance(JsonResourceSession.class.getClassLoader(),
        new Class<?>[] {JsonResourceSession.class}, (_, method, arguments) -> {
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
