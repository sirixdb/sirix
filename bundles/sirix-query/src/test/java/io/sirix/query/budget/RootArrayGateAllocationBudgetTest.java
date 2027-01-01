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

import java.nio.file.Path;
import java.util.List;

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

}
