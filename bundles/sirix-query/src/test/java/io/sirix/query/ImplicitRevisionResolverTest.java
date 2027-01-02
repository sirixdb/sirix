package io.sirix.query;

import io.brackit.query.ErrorCode;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.json.Array;
import io.sirix.JsonTestHelper;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.compiler.expression.VectorizedPipelineExpr;
import io.sirix.query.compiler.optimizer.VectorizedRoutingStage;
import io.sirix.query.compiler.vectorized.ColumnType;
import io.sirix.query.compiler.vectorized.ComparisonOperator;
import io.sirix.query.compiler.vectorized.VectorizedPredicate;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

/**
 * QRY-801 (spec/QRY-query-execution.md): a store's implicit-revision resolver answers every
 * revision a query does not name, on every route the optimizer may choose and in every function
 * that starts from the most recent revision.
 *
 * <p>
 * One history serves all cases. Revision 1 stores the records; revision 2 installs a projection
 * index and a CAS index; revision 3 appends a record; revision 4 deletes the first one. A store
 * whose resolver answers revision 2 must answer as of revision 2, and the default store as of the
 * most recent revision, 4. An XML history of two revisions checks the XML store the same way.
 */
public final class ImplicitRevisionResolverTest {

  private static final int PINNED = 2;

  @TempDir
  Path directory;

  @BeforeEach
  public void setUp() {
    JsonTestHelper.deleteEverything();
    ProjectionIndexRegistry.clear();
    SequentialPipelineStrategy.setVectorizedExecutor(null);
  }

  @AfterEach
  public void tearDown() {
    ProjectionIndexRegistry.clear();
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    JsonTestHelper.deleteEverything();
  }

  /** Without a resolver of its own, a store resolves to the most recent revision, as before. */
  @Test
  public void theDefaultResolverAnswersTheMostRecentRevision() throws Exception {
    createHistory();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      assertTrue(store.implicitRevisions() == ImplicitRevisionResolver.MOST_RECENT);
      assertEquals("4", run(store, "sdb:most-recent-revision(jn:doc('db','ages'))"));
    }
  }

  /**
   * Each row is a query and its answer under the pin and at the head. The vectorized pipeline serves
   * the FLWOR aggregates, the projection the aggregates over the indexed column, the CAS index the
   * filtered names, and the generic pipeline the rest; the functions answer from the resolved
   * revision as the most recent one, and a forward temporal navigation stops there - on an
   * object/array item, which navigates itself, and on a value item, which is re-read per revision.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      textBlock = """
          sum(for $r in jn:doc('db','ages')[] return $r.age)                                  | 3     | 6
          max(for $r in jn:doc('db','ages')[] return $r.age)                                  | 2     | 4
          count(for $r in jn:doc('db','ages')[] where $r.age gt 1 return $r)                  | 1     | 2
          sum(jn:doc('db','ages')[].age)                                                      | 3     | 6
          string-join(for $r in jn:doc('db','ages')[] return string($r.age), ' ')            | 1 2   | 2 4
          string-join(for $u in jn:doc('db','people').users[] where $u.age gt 1 return $u.name, ' ') | b | b d
          sdb:revision(jn:doc('db','ages'))                                                   | 2     | 4
          sdb:most-recent-revision(jn:doc('db','ages'))                                       | 2     | 4
          sdb:is-deleted(jn:doc('db','ages', 1)[0])                                           | false | true
          sdb:revision(jn:last-existing(jn:doc('db','ages', 1)[0]))                           | 2     | 3
          count(jn:first-existing(jn:doc('db','ages', 3)[2]))                                 | 0     | 1
          count(sdb:item-history(jn:doc('db','ages', 3)[2]))                                  | 0     | 1
          count(jn:all-times(jn:doc('db','ages')))                                            | 2     | 4
          sdb:revision(jn:last(jn:doc('db','ages')))                                          | 2     | 4
          count(jn:next(jn:doc('db','ages', 2)))                                              | 0     | 1
          count(jn:future(jn:doc('db','ages', 1)))                                            | 1     | 3
          count(jn:all-times(jn:doc('db','ages', 1)[0].age))                                  | 2     | 3
          count(jn:last(jn:doc('db','ages', 1)[0].age))                                       | 1     | 0
          count(jn:previous(jn:doc('db','ages', 2)))                                          | 1     | 1
          count(jn:past(jn:doc('db','ages', 3)))                                              | 2     | 2
          string-join(for $k in jn:last(bit:fields(jn:doc('db','people', 1).users[1]))[] return string($k), ' ') | age name | age name
          string-join(for $v in jn:last(bit:values(jn:doc('db','people', 1).users[1]))[] return string($v), ' ') | 2 b | 2 b
          """)
  public void everyImplicitSelectionReadsTheResolvedRevision(final String query, final String pinned, final String head)
      throws Exception {
    createHistory();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build()) {
      assertEquals(pinned, run(store, query), "under the resolver");
    }
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      assertEquals(head, run(store, query), "at the most recent revision");
    }
  }

  /**
   * An item that is a view of its array keeps that view when a forward navigation answers the node in
   * the resolved revision: a positional slice stays the same window, it does not widen to the whole
   * array. The key and value arrays of an object are covered by the query table above.
   */
  @Test
  public void aForwardNavigationKeepsThePositionalSliceOfItsArray() throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final Array array = (Array) new Query(chain, "jn:doc('db','ages', 1)").execute(ctx);
      assertEquals(2, array.len(), "the whole array holds both records in revision 1");
      ctx.bind(new QNm("slice"), array.range(new Int32(0), new Int32(1)));
      final String window =
          "declare variable $slice external; " + "string-join(for $r in jn:last($slice)[] return string($r.age), ' ')";
      assertEquals("1", run(ctx, chain, window));
    }
  }

  /**
   * The resolver is asked with the session of the resource whose revision it resolves: QRY-801's
   * session names the resource the engine opened and the database directory it lies in, so a resolver
   * reads both off it.
   */
  @Test
  public void theResolverIsAskedForTheResourceItResolves() throws Exception {
    createHistory();
    final List<String> asked = new ArrayList<>();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> {
      final Path opened = session.getResourceConfig().getResource();
      asked.add(opened.getParent().getParent().getFileName() + "/" + opened.getFileName() + "@"
          + session.getMostRecentRevisionNumber());
      return PINNED;
    }).build()) {
      assertEquals("3", run(store, "sum(for $r in jn:doc('db','ages')[] return $r.age)"));
      // The functions ask for the resource of the item they start from.
      assertEquals("2", run(store, "sdb:most-recent-revision(jn:doc('db','ages', 1))"));
    }
    assertTrue(!asked.isEmpty() && asked.stream().allMatch("db/ages@4"::equals), asked.toString());
  }

  /**
   * Without a record history the temporal functions walk the revisions instead of reading the
   * record's revision list; the walk too treats the resolved revision as the most recent one, and
   * includes it. Revision 0, the empty revision a resource is created with, answers nothing: a
   * resolver answers it for a resource that had no document yet.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      sdb:revision(jn:last-existing(jn:doc('db','ages', 1)[0]))  | 2 | 2
      sdb:revision(jn:last-existing(jn:doc('db','ages', 1)[0]))  | 4 | 3
      count(jn:first-existing(jn:doc('db','ages', 3)[2]))        | 2 | 0
      sdb:revision(jn:first-existing(jn:doc('db','ages', 3)[2])) | 3 | 3
      sdb:is-deleted(jn:doc('db','ages', 1)[0])                  | 3 | false
      sdb:is-deleted(jn:doc('db','ages', 1)[0])                  | 4 | true
      count(jn:last-existing(sdb:select-item(jn:doc('db','ages', 1), 0))) | 0 | 0
      """)
  public void withoutRecordHistoryTheTemporalFunctionsStopAtTheResolvedRevision(final String query, final int resolved,
      final String expected) throws Exception {
    createHistory(false);
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> resolved).build()) {
      assertEquals(expected, run(store, query));
    }
  }

  /**
   * A chain bound to a session builds an executor at that session's most recent revision; under a
   * resolver that answers an older one, that executor must not serve a {@code jn:doc} without a
   * revision.
   */
  @Test
  public void aSessionBoundExecutorServesOnlyTheResolvedRevision() throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("ages");
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store, session);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, "sum(for $r in jn:doc('db','ages')[] return $r.age)").serialize(ctx, writer);
      writer.flush();
      assertEquals("3", out.toString(StandardCharsets.UTF_8).trim());
    }
  }

  /**
   * A chain bound to the resolved revision builds its executor there; that executor serves the
   * {@code jn:doc} without a revision from the projection index instead of the generic pipeline.
   */
  @Test
  public void aSessionBoundExecutorAtTheResolvedRevisionServesFromTheProjection() throws Exception {
    createHistory();
    SirixVectorizedExecutor.resetProjectionAggregateCounters();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("ages");
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(null, store, session, PINNED);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, "sum(for $r in jn:doc('db','ages')[] return $r.age)").serialize(ctx, writer);
      writer.flush();
      assertEquals("3", out.toString(StandardCharsets.UTF_8).trim());
    }
    assertTrue(SirixVectorizedExecutor.projectionAggregatesServed() > 0,
        "the executor bound to the resolved revision did not serve");
  }

  /**
   * A store implementation that chooses no resolver reads the most recent revision, as before
   * QRY-801.
   */
  @Test
  public void aStoreWithoutAResolverOfItsOwnAnswersTheMostRecentRevision() {
    assertSame(ImplicitRevisionResolver.MOST_RECENT, mock(JsonDBStore.class, CALLS_REAL_METHODS).implicitRevisions());
    assertSame(ImplicitRevisionResolver.MOST_RECENT, mock(XmlDBStore.class, CALLS_REAL_METHODS).implicitRevisions());
  }

  /** The projection route reads the projection of the resolved revision, not the head's. */
  @Test
  public void theProjectionRouteServesTheResolvedRevision() throws Exception {
    createHistory();
    SirixVectorizedExecutor.resetProjectionAggregateCounters();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build()) {
      assertEquals("3", run(store, "sum(for $r in jn:doc('db','ages')[] return $r.age)"));
      assertEquals("2", run(store, "max(for $r in jn:doc('db','ages')[] return $r.age)"));
    }
    assertTrue(SirixVectorizedExecutor.projectionAggregatesServed() > 0,
        "the projection never served the aggregates: the route under the resolver was not exercised");
  }

  /**
   * Revision 1 predates the projection and CAS indexes: a route planned against it finds no index and
   * the generic pipeline answers the revision 1 values, not an index of a later revision.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
      sum(for $r in jn:doc('db','ages')[] return $r.age)                                  | 3
      max(for $r in jn:doc('db','ages')[] return $r.age)                                  | 2
      string-join(for $u in jn:doc('db','people').users[] where $u.age gt 1 return $u.name, ' ') | b
      """)
  public void aRevisionBeforeTheIndexesIsServedWithoutThem(final String query, final String expected) throws Exception {
    createHistory();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> 1).build()) {
      assertEquals(expected, run(store, query));
    }
  }

  /**
   * QRY-801: the optimizer plans an implicit selection against the revision the resolver answers,
   * never against the resource's head.
   *
   * <p>
   * The answers cannot tell the two plans apart: a route whose index is absent in the revision
   * finally selected falls back to the generic pipeline at execution and returns the same values, so
   * {@link #aRevisionBeforeTheIndexesIsServedWithoutThem} would pass either way. The oracle is the
   * route the compiler chose, read from the optimized plan the way
   * {@link #unresolvedExplicitOperandsKeepTheirIndexRoute} reads it. The head's route is asserted
   * first as the premise: without it the pinned expectation would hold vacuously.
   * </p>
   */
  @Test
  public void anImplicitSelectionIsPlannedAgainstTheResolvedRevision() throws Exception {
    createHistory();
    final String query = "count(for $u in jn:doc('db','people').users[] where $u.age eq 1 return $u)";
    try (final BasicJsonDBStore head = BasicJsonDBStore.newBuilder().location(directory).build()) {
      assertTrue(isIndexRouted(head, query), "the premise: planned against the head, the CAS index routes this shape");
    }
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> 1).build()) {
      assertEquals("1", run(store, query), "revision 1 still holds the record the head deleted");
      assertFalse(isIndexRouted(store, query),
          "revision 1 predates the CAS index, so the plan built against it routes through none");
    }
  }

  /**
   * The XML store resolves the same way: {@code xn:doc} without a revision, the collection's
   * documents and {@code sdb:most-recent-revision} of an XML node.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      count(xn:doc('xdb','res')//i)                  | 1 | 2
      count(collection('xdb')//i)                    | 1 | 2
      sdb:most-recent-revision(xn:doc('xdb','res'))  | 1 | 2
      """)
  public void anXmlStoreResolvesTheSameWay(final String query, final String pinned, final String head)
      throws Exception {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      runXml(store, "xn:store('xdb','res',<items><i>1</i></items>)");
      // An XML update names the revision it starts from.
      runXml(store, "insert node <i>2</i> into xn:doc('xdb','res', 1)/items");
    }
    try (final BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory).implicitRevisions(session -> 1).build()) {
      assertEquals(pinned, runXml(store, query), "under the resolver");
    }
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      assertEquals(head, runXml(store, query), "at the most recent revision");
    }
  }

  /**
   * A resolved revision of 0, the empty revision a resource is created with and what a floor at an
   * instant before its first commit answers, means the resource held no document then: the collection
   * answers none, in XML as in JSON and as the point-in-time path already did.
   */
  @Test
  public void aResolvedEmptyRevisionAnswersNoDocument() throws Exception {
    createHistory();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> 0).build()) {
      assertEquals("0", run(store, "count(jn:doc('db','ages'))"));
      assertEquals("0", run(store, "count(jn:collection('db'))"));
    }
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      runXml(store, "xn:store('xdb','res',<items><i>1</i></items>)");
    }
    try (final BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory).implicitRevisions(session -> 0).build()) {
      assertEquals("0", runXml(store, "count(xn:doc('xdb','res'))"));
      assertEquals("0", runXml(store, "count(collection('xdb'))"));
      // fn:doc asks the collection for its single document and refuses when there is none.
      final QueryException missing = assertThrows(QueryException.class, () -> runXml(store, "doc('xdb')"));
      assertEquals(ErrorCode.ERR_DOCUMENT_NOT_FOUND, missing.getCode());
    }
  }

  /**
   * A function that reads "the document" of a resource must refuse a resolved empty revision as a
   * missing resource, as {@code jn:valid-at} does, instead of dereferencing nothing: under a pin the
   * document of a resource first committed after the pinned instant is absent.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {"jn:diff('db','ages', 1, 2)", "jn:valid-at('db','ages', xs:dateTime('2025-01-01T00:00:00Z'))"})
  public void aDocumentReadRefusesAResolvedEmptyRevision(final String query) throws Exception {
    createHistory();
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> 0).build()) {
      final QueryException failure = assertThrows(QueryException.class, () -> run(store, query));
      assertTrue(failure.getMessage().contains("Resource not found"), failure.getMessage());
    }
  }

  /** The XML diff reads the document the same way and refuses it the same way. */
  @Test
  public void theXmlDocumentReadRefusesAResolvedEmptyRevision() throws Exception {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      runXml(store, "xn:store('xdb','res',<items><i>1</i></items>)");
      runXml(store, "insert node <i>2</i> into xn:doc('xdb','res', 1)/items");
    }
    try (final BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory).implicitRevisions(session -> 0).build()) {
      final QueryException failure =
          assertThrows(QueryException.class, () -> runXml(store, "xn:diff('xdb','res', 1, 2)"));
      assertTrue(failure.getMessage().contains("Resource not found"), failure.getMessage());
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      count(jn:future(jn:doc('db','ages', 1)))                       | 1 | 2
      count(jn:future(jn:doc('db','ages', 1), true()))               | 2 | 3
      count(jn:future(jn:doc('db','ages', 2)))                       | 0 | 1
      count(jn:future(jn:doc('db','ages', 2), true()))               | 1 | 2
      count(jn:future(jn:doc('db','ages', 3), true()))               | 0 | 1
      count(jn:all-times(jn:doc('db','ages', 1)))                    | 2 | 3
      count(jn:all-times(jn:doc('db','ages', 3)))                    | 2 | 3
      count(jn:future(jn:doc('db','ages', 1)[0]))                    | 1 | 2
      count(jn:future(jn:doc('db','ages', 1)[0].age))                | 1 | 2
      count(jn:future(jn:doc('db','ages', 2)[0].age))                | 0 | 1
      count(jn:all-times(jn:doc('db','ages', 1)[0].age))             | 2 | 3
      count(jn:future(bit:fields(jn:doc('db','ages', 1)[0])[0]))      | 1 | 2
      count(jn:all-times(bit:fields(jn:doc('db','ages', 1)[0])[0]))   | 2 | 3
      """)
  public void aRunTheCeilingCutsRetainsOnlyYieldedReaders(final String query, final String expected, final int readers)
      throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("ages");
      final int before = session.activeTrxCount();
      assertEquals(expected, run(ctx, chain, query));
      assertEquals(readers, session.activeTrxCount() - before, query);
    }
  }

  /**
   * QRY-801: {@code jn:last} answers the item's node in the resolved revision, so it answers nothing
   * for a node that does not exist there - and the reader it opened to look releases, because a
   * bounded navigation retains only the readers it yields (the rule
   * {@link #aRunTheCeilingCutsRetainsOnlyYieldedReaders} states for a run).
   *
   * <p>
   * The item is the record revision 3 appends, selected explicitly; the resolver pins revision 2,
   * where its node key is absent. The one reader the run may retain is the explicit
   * {@code jn:doc('db','ages', 3)} the selection itself opened.
   * </p>
   */
  @Test
  public void aCeilingWithoutTheNodeAnswersNothingAndRetainsNoReader() throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("ages");
      final int before = session.activeTrxCount();
      assertEquals("0", run(ctx, chain, "count(jn:last(jn:doc('db','ages', 3)[2]))"));
      assertEquals(1, session.activeTrxCount() - before, "only the explicit selection's reader stays open");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:future($view)", "jn:future($view, true())", "jn:all-times($view)"})
  public void aBoundedRunPreservesArrayViews(final String navigation) throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final Array array = (Array) new Query(chain, "jn:doc('db','ages', 1)").execute(ctx);
      ctx.bind(new QNm("view"), array.range(new Int32(0), new Int32(1)));
      final String values = "declare variable $view external; string-join(for $a in " + navigation
          + " return string-join(for $r in $a[] return string($r.age), ' '), ';')";
      final String repeated = navigation.equals("jn:future($view)")
          ? "1"
          : "1;1";
      assertEquals(repeated, run(ctx, chain, values));
      for (final String projection : List.of("fields", "values")) {
        final String query =
            "let $view := bit:" + projection + "(jn:doc('db','people', 1).users[1]) " + "return string-join(for $a in "
                + navigation + " return string-join(for $v in $a[] return string($v), ' '), ';')";
        final String one = projection.equals("fields")
            ? "age name"
            : "2 b";
        assertEquals(navigation.equals("jn:future($view)")
            ? one
            : one + ";" + one, run(ctx, chain, query));
      }
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      textBlock = """
          jn:doc('db','ages', 1)                          | string-join(for $r in $accepted[] return string($r.age), ' ') | 1 2 | false
          jn:doc('db','ages', 1)                          | string-join(for $r in $accepted[] return string($r.age), ' ') | 1   | true
          jn:doc('db','ages', 1)[0]                       | string($accepted.age)                                       | 1   | false
          jn:doc('db','ages', 1)[0].age                   | string($accepted)                                           | 1   | false
          bit:fields(jn:doc('db','ages', 1)[0])[0]         | string($accepted) eq 'age'                                  | true | false
          bit:fields(jn:doc('db','ages', 1)[0])            | string-join(for $v in $accepted[] return string($v), ' ')     | age | false
          bit:values(jn:doc('db','ages', 1)[0])            | string-join(for $v in $accepted[] return string($v), ' ')     | 1   | false
          """)
  public void closingABoundedHistoryKeepsOnlyItsYieldedReader(final String selection, final String read,
      final String expected, final boolean slice) throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> 3).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final Sequence loaded = new Query(chain, selection).execute(ctx);
      final Item source = slice
          ? (Item) ((Array) loaded).range(new Int32(0), new Int32(1))
          : (Item) loaded;
      ctx.bind(new QNm("source"), source);
      final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("ages");
      for (final String navigation : List.of("jn:future", "jn:all-times")) {
        final int before = session.activeTrxCount();
        final Sequence history =
            new Query(chain, "declare variable $source external; " + navigation + "($source)").execute(ctx);
        final Item accepted;
        try (final Iter iterator = history.iterate()) {
          accepted = iterator.next();
          assertNotNull(accepted);
        }
        assertEquals(before + 1, session.activeTrxCount(), navigation);
        assertFalse(((JsonDBItem) accepted).getTrx().isClosed());
        ctx.bind(new QNm("accepted"), accepted);
        assertEquals(expected, run(ctx, chain, "declare variable $accepted external; " + read));
      }
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      textBlock = """
          jn:doc('db','ages', 1)[0]                 | sdb:revision($retained.age) | string($v.age)                                           | 1        | false
          jn:doc('db','ages', 1)                    | $retained[0].age | string-join(for $r in $v[] return string($r.age), ' ')     | 1 2      | false
          jn:doc('db','ages', 1)                    | $retained[0].age | string-join(for $r in $v[] return string($r.age), ' ')     | 1        | true
          bit:fields(jn:doc('db','people', 1).users[1]) | $retained[0] | string-join(for $r in $v[] return string($r), ' ')         | age name | false
          bit:values(jn:doc('db','people', 1).users[1]) | $retained[0] | string-join(for $r in $v[] return string($r), ' ')         | 2 b      | false
          """)
  public void retainedStructuralItemsNavigateTheirOwnHistoryAfterSiblingAccess(final String selection,
      final String siblingAccess, final String read, final String expected, final boolean slice) throws Exception {
    createHistory();
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> PINNED).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final Sequence loaded = new Query(chain, selection).execute(ctx);
      final JsonDBItem retained = (JsonDBItem) (slice
          ? ((Array) loaded).range(new Int32(0), new Int32(1))
          : loaded);
      final long nodeKey = retained.getNodeKey();
      final JsonNodeReadOnlyTrx shared = retained.getTrx();
      ctx.bind(new QNm("retained"), retained);
      for (final String navigation : List.of("jn:future($retained)", "jn:future($retained, true())",
          "jn:all-times($retained)", "jn:past($retained, true())")) {
        run(ctx, chain, "declare variable $retained external; " + siblingAccess);
        assertNotEquals(nodeKey, shared.getNodeKey(), "the sibling access displaces the shared reader");
        final String result = run(ctx, chain,
            "declare variable $retained external; string-join(for $v in " + navigation + " return " + read + ", ';')");
        final String answer =
            navigation.equals("jn:future($retained)") || navigation.equals("jn:past($retained, true())")
                ? expected
                : expected + ";" + expected;
        assertEquals(answer, result, navigation);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void optimizerProbesResolveOnlyImplicitDocumentSelections(final boolean indexed) throws Exception {
    final String row = "{\"age\":1,\"nested\":{\"score\":7},"
        + "\"_validFrom\":\"2020-01-01T00:00:00Z\",\"_validTo\":\"2030-01-01T00:00:00Z\"}";
    final String timestamp;
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(store, "jn:store('db','probe','[" + row + "]',{\"useConventionalValidTime\":true,"
          + "\"autoCreateValidTimeIndex\":" + indexed + "})");
      if (indexed) {
        run(store, "let $d := jn:doc('db','probe') let $i := jn:create-cas-index($d,'xs:integer','/[]/age') "
            + "return sdb:commit($d)");
      } else {
        run(store, "sdb:commit(jn:doc('db','probe'))");
      }
      run(store, "append json " + row + " into jn:doc('db','probe')");
      try (final var reader = store.lookup("db").getDatabase().beginResourceSession("probe").beginNodeReadOnlyTrx(1)) {
        timestamp = reader.getRevisionTimestamp().toString();
      }
    }
    final AtomicInteger resolutions = new AtomicInteger();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> {
      resolutions.incrementAndGet();
      return 2;
    }).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      ctx.bind(new QNm("stamp"), new DateTime(timestamp));
      final List<String> sources = List.of("jn:doc('db','probe')", "jn:doc('db','probe',-1)", "jn:doc('db','probe',())",
          "jn:doc('db','probe',1)", "jn:doc('db','probe',2)", "jn:open('db','probe',xs:dateTime('" + timestamp + "'))",
          "jn:doc('db','probe',$revision)", "jn:open('db','probe',$stamp)", "jn:doc('db','probe',$head)");
      resolutions.set(0);
      assertEquals("1", run(ctx, chain, "count(jn:open-bitemporal('db','probe',xs:dateTime('" + timestamp
          + "'),xs:dateTime('2025-01-01T00:00:00Z')))"));
      assertEquals(0, resolutions.get(), "explicit bitemporal source bootstrap");
      ctx.bind(new QNm("revision"), new Int32(1));
      ctx.bind(new QNm("head"), new Int32(-1));
      for (int i = 0; i < sources.size(); i++) {
        final String source = sources.get(i);
        final List<String> queries = List.of("count(for $r in " + source + "[] where $r.age eq 1 return $r)",
            "sum(" + source + "[].nested.score)",
            "count(for $r in " + source + "[] where xs:dateTime($r._validFrom) le "
                + "xs:dateTime('2025-01-01T00:00:00Z') and xs:dateTime('2025-01-01T00:00:00Z') le "
                + "xs:dateTime($r._validTo) return $r)");
        for (int shape = 0; shape < queries.size(); shape++) {
          resolutions.set(0);
          final String query = "declare variable $revision external; declare variable $head external; "
              + "declare variable $stamp external; " + queries.get(shape);
          assertEquals(shape == 1
              ? "7"
              : "1", run(ctx, chain, query), query);
          if (i < 3 || i == 8) {
            assertTrue(resolutions.get() > 0, query);
          } else {
            assertEquals(0, resolutions.get(), query);
          }
        }
      }
    }
  }

  /**
   * QRY-801: a refusal from the resolver the vectorized pipeline asks reaches the caller unchanged
   * and leaves the resource session it asked about open, so a borrower that already holds the
   * database's shared session keeps reading through it.
   *
   * <p>
   * The expression is built here as {@code SirixTranslator} builds it, from the properties the
   * vectorized routing stage writes: that stage is disabled in {@code SirixOptimizer}, so no query
   * shape reaches this expression, and only its own interface can state its contract.
   * </p>
   */
  @Test
  public void aRefusedVectorizedSourceKeepsTheBorrowedResourceSessionUsable() throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(store, "jn:store('db','probe','[{\"age\":1}]')");
    }
    final AtomicReference<RuntimeException> refusal = new AtomicReference<>();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> {
      final IllegalStateException thrown = new IllegalStateException("pin is gone");
      refusal.set(thrown);
      throw thrown;
    }).build(); final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store)) {
      final Database<JsonResourceSession> database = store.lookup("db").getDatabase();
      final JsonResourceSession session = database.beginResourceSession("probe");
      assertEquals(0, session.activeTrxCount(), "the premise: nothing reads through the session yet");
      final Expr pipeline = new VectorizedPipelineExpr(
          Map.of("databaseName", "db", "resourceName", "probe", VectorizedRoutingStage.VECTORIZED_PREDICATES,
              List.of(new VectorizedPredicate("age", ComparisonOperator.EQ, 1L, ColumnType.INT64)),
              VectorizedRoutingStage.VECTORIZED_ROUTE, "columnar"));

      final RuntimeException caught = assertThrows(RuntimeException.class, () -> pipeline.evaluate(ctx, null));

      assertSame(refusal.get(), caught, "the refusal reaches the caller unchanged");
      assertFalse(session.isClosed(), "the borrowed session stays open");
      assertSame(session, database.beginResourceSession("probe"), "and stays the database's session");
      try (final var reader = session.beginNodeReadOnlyTrx(1)) {
        assertTrue(reader.moveToFirstChild(), "the borrowed session still reads the document");
      }
    }
  }

  /**
   * QRY-801: the vectorized pipeline asks the resolver for a source that names no revision, and only
   * for such a source. Its properties carry the revision the routing stage read off the
   * {@code jn:doc} literal, which is absent when the call named none and {@code -1} when it named the
   * most recent one; both spell an implicit selection, and any other value is explicit and is opened
   * as named.
   *
   * <p>
   * The expression is built here as {@code SirixTranslator} builds it, for the reason
   * {@link #aRefusedVectorizedSourceKeepsTheBorrowedResourceSessionUsable} gives: no query shape
   * reaches it, so only its own interface can state its contract. Revision 1 holds one matching
   * record and revision 2 holds two, so the row count names the revision that was read.
   * </p>
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      1  | 1 | false
      -1 | 2 | true
      """)
  public void theVectorizedPipelineReadsTheRevisionItsSourceNames(final int revision, final int rows,
      final boolean resolved) throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(store, "jn:store('db','probe','[{\"age\":1}]')");
      run(store, "append json {\"age\":1} into jn:doc('db','probe')");
    }
    final AtomicInteger resolutions = new AtomicInteger();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> {
      resolutions.incrementAndGet();
      return session.getMostRecentRevisionNumber();
    }).build(); final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store)) {
      final Expr pipeline = new VectorizedPipelineExpr(Map.of("databaseName", "db", "resourceName", "probe", "revision",
          revision, VectorizedRoutingStage.VECTORIZED_PREDICATES,
          List.of(new VectorizedPredicate("age", ComparisonOperator.EQ, 1L, ColumnType.INT64)),
          VectorizedRoutingStage.VECTORIZED_ROUTE, "columnar"));

      final Sequence result = pipeline.evaluate(ctx, null);

      int answered = 0;
      try (final Iter iterator = result.iterate()) {
        while (iterator.next() != null) {
          answered++;
        }
      }
      assertEquals(rows, answered, "the revision the source names decides the rows");
      assertEquals(resolved, resolutions.get() > 0, "only a source naming no revision resolves one");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anEmptyImplicitHeadHasNoTemporalDocumentEvenAtNodeZero(final boolean history) throws Exception {
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).storeNodeHistory(history).build()) {
      run(store, "jn:store('db','late','{\"value\":100,\"items\":[1,2]}')");
    }
    for (final boolean pinned : new boolean[] {true, false}) {
      final var builder = BasicJsonDBStore.newBuilder().location(directory);
      if (pinned) {
        builder.implicitRevisions(session -> 0);
      }
      try (final BasicJsonDBStore store = builder.build();
          final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
          final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        for (final String source : List.of("sdb:select-item(jn:doc('db','late',1),0)", "jn:doc('db','late',1)",
            "jn:doc('db','late',1).items", "jn:doc('db','late',1).value", "bit:fields(jn:doc('db','late',1))[0]",
            "bit:values(jn:doc('db','late',1))")) {
          assertEquals("1", run(ctx, chain, "count(" + source + ")"), "explicit selection");
          for (final String function : List.of("jn:last", "jn:first-existing", "jn:last-existing",
              "sdb:item-history")) {
            assertEquals(pinned
                ? "0"
                : "1", run(ctx, chain, "count(" + function + "(" + source + "))"), function + ": " + source);
          }
          assertEquals(pinned
              ? "true"
              : "false", run(ctx, chain, "sdb:is-deleted(" + source + ")"), source);
        }
        final String root = "sdb:select-item(jn:doc('db','late',1),0)";
        assertEquals(pinned
            ? "0"
            : "1", run(ctx, chain, "sdb:most-recent-revision(" + root + ")"));
        assertEquals(pinned
            ? "0"
            : "1", run(ctx, chain, "count(jn:future(" + root + ",true()))"));
        assertEquals(pinned
            ? "0"
            : "1", run(ctx, chain, "count(jn:all-times(" + root + "))"));
        assertEquals("0", run(ctx, chain, "count(jn:next(" + root + "))"));
        assertEquals("1", run(ctx, chain, "count(jn:first(" + root + "))"));
      }
    }
  }

  private void createHistory() throws Exception {
    createHistory(true);
  }

  private void createHistory(final boolean recordHistory) throws Exception {
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).storeNodeHistory(recordHistory).build()) {
      run(store, "jn:store('db','ages','[{\"age\":1},{\"age\":2}]')");
      run(store, "jn:store('db','people','{\"users\":[{\"age\":1,\"name\":\"a\"},{\"age\":2,\"name\":\"b\"}]}')");
      run(store, "let $doc := jn:doc('db','ages') let $i := jn:create-projection-index($doc, '/[]', ('/[]/age'), "
          + "('long')) return sdb:commit($doc)");
      run(store, "let $doc := jn:doc('db','people') let $i := jn:create-cas-index($doc, 'xs:integer', "
          + "'/users/[]/age') return sdb:commit($doc)");
      run(store, "append json {\"age\":4} into jn:doc('db','ages')");
      run(store, "append json {\"age\":4,\"name\":\"d\"} into jn:doc('db','people').users");
      run(store, "delete json jn:doc('db','ages')[0]");
      run(store, "delete json jn:doc('db','people').users[0]");
    }
  }

  /**
   * QRY-801: an explicit revision or instant that only resolves at runtime is planned against the
   * resource's physical head, so it keeps the index route it would take without a resolver - the
   * probe must neither consult the resolver nor cost the rewrite.
   *
   * <p>
   * The oracle is QRY-801's rule plus the route the same query shape takes with an implicit
   * selection: whatever the implicit source routes, the explicit one must route too. The route is
   * read from the compiler's optimized plan, the artifact {@code ?plan=true} serializes - a CAS, path
   * or name rewrite leaves an {@code IndexExpr} node in it, the valid-time rewrite a
   * {@code scan-valid-time-index} call. A walker that declines the probe returns the same numbers
   * from a full scan, so the answers alone cannot reject it; the plan can.
   * </p>
   */
  @Test
  public void unresolvedExplicitOperandsKeepTheirIndexRoute() throws Exception {
    final String row = "{\"age\":1,\"nested\":{\"score\":7},"
        + "\"_validFrom\":\"2020-01-01T00:00:00Z\",\"_validTo\":\"2030-01-01T00:00:00Z\"}";
    final String timestamp;
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(store, "jn:store('db','probe','[" + row + "]',{\"useConventionalValidTime\":true,"
          + "\"autoCreateValidTimeIndex\":true})");
      run(store, "let $d := jn:doc('db','probe') " + "let $c := jn:create-cas-index($d,'xs:integer','/[]/age') "
          + "let $p := jn:create-path-index($d,'/[]/nested/score') return sdb:commit($d)");
      try (final var reader = store.lookup("db").getDatabase().beginResourceSession("probe").beginNodeReadOnlyTrx(2)) {
        timestamp = reader.getRevisionTimestamp().toString();
      }
    }

    final AtomicInteger resolutions = new AtomicInteger();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).implicitRevisions(session -> {
      resolutions.incrementAndGet();
      return session.getMostRecentRevisionNumber();
    }).build();
        final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      ctx.bind(new QNm("stamp"), new DateTime(timestamp));
      ctx.bind(new QNm("revision"), new Int32(2));
      final String declarations = "declare variable $revision external; declare variable $stamp external; ";
      // Each explicit source selects revision 2, none of them as an Int32 literal the compiler can
      // read - a timestamp, a variable timestamp, a variable revision, a constructed revision.
      final List<String> explicitSources = List.of("jn:open('db','probe',xs:dateTime('" + timestamp + "'))",
          "jn:open('db','probe',$stamp)", "jn:doc('db','probe',$revision)", "jn:doc('db','probe',xs:int(2))");
      final List<String> shapes = List.of("count(for $r in %s[] where $r.age eq 1 return $r)", "sum(%s[].nested.score)",
          "count(for $r in %s[] where xs:dateTime($r._validFrom) le xs:dateTime('2025-01-01T00:00:00Z') "
              + "and xs:dateTime('2025-01-01T00:00:00Z') le xs:dateTime($r._validTo) return $r)");
      final List<String> answers = List.of("1", "7", "1");

      int routedShapes = 0;
      for (int shape = 0; shape < shapes.size(); shape++) {
        final String implicitQuery = declarations + shapes.get(shape).formatted("jn:doc('db','probe')");
        resolutions.set(0);
        assertEquals(answers.get(shape), run(ctx, chain, implicitQuery), implicitQuery);
        assertTrue(resolutions.get() > 0, "an implicit selection resolves: " + implicitQuery);
        final boolean implicitRoutes = isIndexRouted(store, implicitQuery);
        if (implicitRoutes) {
          routedShapes++;
        }
        for (final String source : explicitSources) {
          final String query = declarations + shapes.get(shape).formatted(source);
          resolutions.set(0);
          assertEquals(answers.get(shape), run(ctx, chain, query), query);
          assertEquals(0, resolutions.get(), "an explicit probe resolves nothing: " + query);
          assertEquals(implicitRoutes, isIndexRouted(store, query),
              "an explicit operand must keep the route of its implicit twin: " + query);
        }
      }
      assertTrue(routedShapes > 0, "no shape routed at all - the route assertions would be vacuous");

      // Revision 1 carries none of the indexes: a head-planned route must fall back there and
      // still answer the history rather than the head it was planned against.
      final String beforeTheIndexes =
          declarations + "count(for $r in jn:doc('db','probe',$one)[] where $r.age eq 1 return $r)";
      ctx.bind(new QNm("one"), new Int32(1));
      resolutions.set(0);
      assertEquals("1", run(ctx, chain, "declare variable $one external; " + beforeTheIndexes), beforeTheIndexes);
      assertEquals(0, resolutions.get(), "a runtime revision resolves nothing at compile time");
    }
  }

  /** True iff the optimized plan of {@code query} takes one of the optimizer's index routes. */
  private static boolean isIndexRouted(final JsonDBStore store, final String query) {
    try (final SirixCompileChain chain = new SirixCompileChain(null, store)) {
      chain.compile(query);
      final AST optimized = chain.getOptimizedAST();
      return planContains(optimized, "IndexExpr") || planContains(optimized, "scan-valid-time-index");
    }
  }

  private static boolean planContains(final AST node, final String marker) {
    if (node == null) {
      return false;
    }
    final Object value = node.getValue();
    if (value != null && value.toString().contains(marker)) {
      return true;
    }
    for (int i = 0, n = node.getChildCount(); i < n; i++) {
      if (planContains(node.getChild(i), marker)) {
        return true;
      }
    }
    return false;
  }

  private static String runXml(final BasicXmlDBStore store, final String query) throws Exception {
    try (final SirixQueryContext ctx = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(ctx, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8).trim();
    }
  }

  private static String run(final BasicJsonDBStore store, final String query) throws Exception {
    try (final SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return run(ctx, chain, query);
    }
  }

  private static String run(final SirixQueryContext ctx, final SirixCompileChain chain, final String query)
      throws Exception {
    try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(ctx, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8).trim();
    }
  }
}
