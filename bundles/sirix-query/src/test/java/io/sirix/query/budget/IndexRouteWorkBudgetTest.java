/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.invocation.Invocation;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;

/**
 * QRY-940: the moves of the cursor, the cursors and the path summaries that a lookup in an index
 * needs, never elapsed time. The document has 1,000 records; a scan moves the cursor several
 * thousand times. Before the routes were made exact, they needed two to seven times as many moves
 * and one path summary each.
 */
@Isolated
@Verifies("QRY-940")
final class IndexRouteWorkBudgetTest {

  private static final int RECORDS = 1_000;

  /** What the indexes serve; the numbers are results, moves and opened path summaries. */
  private static final String BUDGETS = """
      CAS  | [].id[?$$.v eq 7]                   | 1    | 4    | 0
      CAS  | [].a.b[?$$.c eq 7]                  | 100  | 600  | 0
      CAS  | [].a.b[?$$.c gt 7 and $$.c lt 9]    | 100  | 600  | 0
      CAS  | [].a[?$$.s eq 's7']                 | 100  | 600  | 0
      CAS  | [].a[?$$.s lt 's1']                 | 100  | 600  | 1
      CAS  | [].a[?$$.s lt 't']                  | 1000 | 6000 | 1
      CAS  | [].a.b[?$$.c lt 1]                  | 100  | 600  | 0
      CAS  | [5].a.b[?$$.c eq 5]                 | 1    | 906  | 0
      CAS  | [].a.o[0][?$$.p eq 7]               | 100  | 1200 | 0
      PATH | [].a.b.c                            | 1000 | 1000 | 0
      PATH | [].a.t                              | 1000 | 1000 | 0
      PATH | [].a.t[]                            | 2000 | 5000 | 0
      PATH | [].a.t[1]                           | 1000 | 3000 | 0
      PATH | [7].a.b                             | 1    | 9980 | 0
      NAME | [].a.b.c                            | 1000 | 2000 | 0
      NAME | [].a.t                              | 1000 | 2000 | 0
      NAME | [7].a.b                             | 1    | 9980 | 0
      """;

  @TempDir
  Path directory;

  /** What the last of some evaluations of a query did. */
  private record Work(String answer, List<JsonNodeReadOnlyTrx> cursors, boolean isFirstClosed, int summaries) {
    long calls(final Predicate<Invocation> kind) {
      return cursors.stream().flatMap(cursor -> mockingDetails(cursor).getInvocations().stream()).filter(kind).count();
    }
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(delimiter = '|', textBlock = BUDGETS)
  void aLookupMovesTheCursorOnlyForItsPostings(final String index, final String path, final int results,
      final int moves, final int summaries) {
    create(index, false);
    final Work work = work("count(D" + path + ")");
    assertEquals(results, Integer.parseInt(work.answer));
    assertEquals(1, work.cursors.size(), "cursors");
    final long counted = work.calls(IndexRouteWorkBudgetTest::isMove);
    assertTrue(counted > 0 && counted <= moves, () -> counted + " moves instead of " + moves);
    assertTrue(work.summaries <= summaries, () -> work.summaries + " path summaries instead of " + summaries);
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"[].a.nowhere", "[0].a.nowhere", "[3].nowhere.t"})
  @DisplayName("a name that no path has is answered without a cursor")
  void anUnknownNameOpensNothing(final String path) {
    // A path index that has every path would give the same, with one cursor.
    create("CAS", false);
    final Work work = work("count(D" + path + ")");
    assertEquals("0", work.answer);
    assertEquals(0, work.cursors.size(), "cursors");
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(delimiter = '|', textBlock = """
      CAS  | count(D[].a.b[?$$.c eq 77])                | 0
      CAS  | count(D[].n[?$$.z eq '5'])                 | error
      CAS  | count(D[].a.o[][?$$.p eq 77])              | 0
      PATH | count(D[2000].a.b)                         | 0
      PATH | D[1].a.t[-5]                               | error
      NAME | count(D[2000].a.b)                         | 0
      """)
  @DisplayName("a lookup that keeps no item, because it finds none or fails, closes its cursor")
  void aLookupWithoutAnAnswerClosesItsCursor(final String index, final String query, final String expected) {
    create(index, false);
    final Work work = work(query);
    assertEquals(expected, work.answer);
    assertFalse(work.cursors.isEmpty());
    assertTrue(work.isFirstClosed, "the cursor of the lookup");
  }

  @Test
  @DisplayName("a revision without the index is scanned, and the cursor of the lookup is closed")
  void aRevisionWithoutTheIndexIsScanned() {
    create("PATH", false);
    // The compiler sees only that some revision is asked for; the index came with the second one.
    final Work work = work("count(for $r in (1, 2) return jn:doc('d','r',$r)[].a.b)");
    assertEquals(Integer.toString(2 * RECORDS), work.answer);
    assertEquals(2, work.cursors.size(), "a lookup for each; the document of the scan stays open in the context");
    assertTrue(work.isFirstClosed, "the cursor of the lookup");
  }

  @Test
  @DisplayName("an answer that comes in another order is put in order, not read again by a scan")
  void anAnswerOutOfOrderIsNotScanned() {
    create("PATH", true);
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":{\"b\":{\"c\":1}}}"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    final Work work = work("count(D[].a.b.c)");
    assertEquals(Integer.toString(RECORDS + 1), work.answer);
    final long moves = work.calls(IndexRouteWorkBudgetTest::isMove);
    assertTrue(moves <= RECORDS + 1, () -> moves + " moves");
    assertFalse(work.isFirstClosed, "the items of the answer read with the cursor of the lookup");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"PATH, 2", "NAME, 4"})
  @DisplayName("members that came late, and not in the order of their objects, are read once")
  void lateMembersAreReadOnce(final String index, final int moves) {
    create(index, false);
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      // The older node has the younger parent.
      for (int record = 2; record > 0; record--) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        for (int i = 0; i < record; i++) {
          writer.moveToRightSibling();
        }
        writer.insertObjectRecordAsLastChild("late", new NumberValue(record));
      }
      writer.commit();
    }
    final Work work = work("count(D[].late)");
    assertEquals("2", work.answer);
    assertEquals(moves, work.calls(IndexRouteWorkBudgetTest::isMove));
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"PATH", "NAME"})
  @DisplayName("a repeated name sends the queries over it to the scan, before the index is read, and no other query")
  void aRepeatedNameIsLeftToTheScan(final String index) {
    create(index, false);
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"id\":1,\"id\":2}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    final Work repeated = work("count(D[].id)");
    assertEquals(Integer.toString(RECORDS + 1), repeated.answer);
    assertTrue(repeated.isFirstClosed, "the cursor of the lookup");
    final Work other = work("count(D[].a.b)");
    assertEquals(Integer.toString(RECORDS), other.answer);
    assertEquals(1, other.cursors.size(), "cursors");
    assertFalse(other.isFirstClosed, "the items of the answer read with the cursor of the lookup");
  }

  @Test
  @DisplayName("one result has no order, so its DeweyID is not read; more have")
  void oneResultNeedsNoOrder() {
    create("PATH", true);
    assertEquals(0L, work("count(D[7].a.b)").calls(IndexRouteWorkBudgetTest::isDeweyID));
    assertTrue(work("count(D[].a.b)").calls(IndexRouteWorkBudgetTest::isDeweyID) >= RECORDS);
  }

  /** Evaluates twice: the first evaluation resolves the path classes, which stay for the revision. */
  @SuppressWarnings("unchecked")
  private Work work(final String query) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var realCollection = store.lookup("d");
      final var realDatabase = realCollection.getDatabase();
      final var realSession = realDatabase.beginResourceSession("r");
      final JsonResourceSession session = mock(JsonResourceSession.class, delegatesTo(realSession));
      final Database<JsonResourceSession> database = mock(Database.class, delegatesTo(realDatabase));
      doReturn(session).when(database).beginResourceSession("r");
      final JsonDBCollection collection = mock(JsonDBCollection.class, delegatesTo(realCollection));
      doReturn(database).when(collection).getDatabase();
      final JsonDBStore observedStore = mock(JsonDBStore.class, delegatesTo(store));
      doReturn(collection).when(observedStore).lookup("d");
      final List<JsonNodeReadOnlyTrx> cursors = new ArrayList<>();
      doAnswer(call -> {
        final JsonNodeReadOnlyTrx cursor = mock(JsonNodeReadOnlyTrx.class,
            delegatesTo(realSession.beginNodeReadOnlyTrx(call.getArgument(0, Integer.class))));
        doReturn(session).when(cursor).getResourceSession();
        cursors.add(cursor);
        return cursor;
      }).when(session).beginNodeReadOnlyTrx(anyInt());
      final List<Integer> opened = new ArrayList<>();
      doAnswer(call -> {
        opened.add(call.getArgument(0, Integer.class));
        return realSession.openPathSummary(call.getArgument(0, Integer.class));
      }).when(session).openPathSummary(anyInt());
      try (var context = SirixQueryContext.createWithJsonStore(observedStore);
          var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(observedStore)) {
        final Query compiled = new Query(chain, query.replace("D", "jn:doc('d','r')"));
        final String first = answer(compiled, context);
        cursors.clear();
        opened.clear();
        clearInvocations(session);
        final String answer = answer(compiled, context);
        assertEquals(first, answer);
        // Now, because the end of the context closes every cursor.
        return new Work(answer, List.copyOf(cursors), !cursors.isEmpty() && cursors.getFirst().isClosed(),
            opened.size());
      }
    }
  }

  private static String answer(final Query query, final SirixQueryContext context) {
    try {
      return String.valueOf(query.evaluate(context));
    } catch (final QueryException e) {
      return "error";
    }
  }

  private static boolean isDeweyID(final Invocation call) {
    return call.getMethod().getName().equals("getDeweyID");
  }

  private static boolean isMove(final Invocation call) {
    return call.getMethod().getName().startsWith("moveTo");
  }

  private void create(final String index, final boolean deweyIDs) {
    final Path databasePath = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (var database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("r").storeDiffs(false).useDeweyIDs(deweyIDs).build());
      try (var session = database.beginResourceSession("r"); var writer = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder(80_000).append('[');
        for (int i = 0; i < RECORDS; i++) {
          json.append(i == 0
              ? ""
              : ",")
              .append("{\"id\":{\"v\":")
              .append(i)
              .append("},\"a\":{\"b\":{\"c\":")
              .append(i % 10)
              .append("},\"s\":\"s")
              .append(i % 10)
              .append("\",\"t\":[1,2],\"o\":[{\"p\":")
              .append(i % 10)
              .append("}]}}");
        }
        // Two values of one path, which no comparison takes together.
        json.append(",{\"n\":{\"z\":\"q\"}},{\"n\":{\"z\":5}}]");
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.commit();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(index), writer);
        writer.commit();
      }
    }
  }

  private static Set<IndexDef> definitions(final String index) {
    return switch (index) {
      case "CAS" -> Set.of(IndexDefs.createCASIdxDef(false, Type.INR,
          // Without the numbers in "t": an index with a value that is no number leaves its filters to a scan.
          Set.of(parse("/[]/id/v", PathParser.Type.JSON), parse("/[]/a/b/c", PathParser.Type.JSON),
              parse("/[]/a/o/[]/p", PathParser.Type.JSON)),
          0, IndexDef.DbType.JSON), IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 1, IndexDef.DbType.JSON));
      case "PATH" -> Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON));
      default -> Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON));
    };
  }
}
