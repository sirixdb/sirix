/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.sdb.explain.QueryPlan;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * QRY-940 by example: the answer of each index next to the one without it. {@code D} is the
 * document.
 */
@Verifies("QRY-940")
final class IndexAnswersTest {

  private static final String DOCUMENT = """
      [{"a":{"c":{"b":1},"e":7}},
       {"a":{"c":{"b":2},"e":8},"t":[[1,2],[3,[4]]]},
       {"a":[{"c":{"b":1},"e":9},{"c":{"b":5}}],"t":[5,6]},
       {"a":{"c":[{"b":1},{"b":3}],"n":null,"s":"x"}},
       {"a":{"n":"k","s":"y"},"t":[[7]]}]""";

  @TempDir
  Path directory;

  @ParameterizedTest(name = "{1} with {0}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      CAS  | D[].a[?$$.c.b eq 2]                            | {"c":{"b":2},"e":8}
      CAS  | D[].a[?$$.c.b eq 1].e                          | 7
      CAS  | D[].a[?$$.c.b gt 1 and $$.c.b lt 9].e          | 8
      CAS  | D[].a[?$$.c.b >= 1 and $$.c.b <= 1].e          | 7
      CAS  | D[].a[][?$$.c.b eq 1]                          | {"c":{"b":1},"e":9}
      CAS  | D[2].a[1][?$$.c.b ge 5]                        | {"c":{"b":5}}
      CAS  | D[].a[?$$.c[].b = 3].s                         | "x"
      CAS  | D[].a[?$$.c[1].b eq 3].s                       | "x"
      CAS  | D[?$$.a.c.b eq 2].a.e                          |
      CAS  | D[].a[?$$.s eq 'x'].s                          | "x"
      CAS  | (D[].a[?$$.s gt 'x' and $$.s lt 'z'].s, D[].a[?$$.s gt 'w'].s) | "y" "x" "y"
      PATH | D[1].t[0].t[1]                                 |
      NAME | D[1].t[0].t[1]                                 |
      PATH | D[1].t[0].t                                    |
      NAME | D[1].t[0].t                                    |
      PATH | [D[1].t[1][1]]                                 | [4]
      PATH | for $x in D[2].t return {"x":$x}               | {"x":5} {"x":6}
      NAME | for $x in D[2].t return {"x":$x}               | {"x":5} {"x":6}
      PATH | for $x in D[4].t return {"x":$x}               | {"x":[7]}
      PATH | D[-1].a.s                                      | "y"
      NAME | D[-2].a.s                                      | "x"
      NAME | let $d := D let $a := $d[].a return $a.e       | 7 8
      PATH | let $n := 'e' return D[].a.$n                  | 7 8
      PATH | for $r in D[].a where $r.c.b eq 1 return $r.e  | 7
      """)
  @DisplayName("each index gives what the scan gives")
  void anIndexGivesWhatTheScanGives(final String index, final String query, final String expected) {
    create(false, index);
    final String text = query.replace("D", "jn:doc('d','r')");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final String answer = expected == null
          ? ""
          : expected;
      assertEquals(answer, answer(new CompileChain(), context, text), "the scan");
      assertEquals(answer, answer(indexed, context, text), "the index");
    }
  }

  @ParameterizedTest(name = "{1} with {0}")
  @CsvSource(delimiter = '|', textBlock = """
      CAS  | true  | D[].a[?$$.c.b eq 1]
      CAS  | true  | D[].a[?$$.c.b gt 1 and $$.c.b lt 9]
      CAS  | true  | D[].a[?$$.c[].b = 3]
      CAS  | false | D[].a[?$$.c.b ne 1]
      CAS  | false | D[].a[?$$.c.b != 1]
      CAS  | false | D[].a[?$$.c.b gt 1 and $$.e lt 9]
      CAS  | false | D[].a[?$$.c.b lt 9 and $$.c.b gt 1]
      CAS  | false | D[].a[?$$.c[].b > 1 and $$.c[].b < 3]
      CAS  | false | let $n := 'b' return D[].a[?$$.c.$n eq 1]
      CAS  | false | D[].a[?1 eq $$.c.b]
      CAS  | true  | D[].a[?$$.c.b >= 1 and $$.c.b <= 1]
      CAS  | true  | D[].a[?$$.c.b gt 1.5 and $$.c.b lt 9]
      CAS  | true  | D[].a[?$$.c[].b gt 1 and $$.c[].b lt 3]
      CAS  | true  | D[].a[?$$.c[0].b > 1 and $$.c[0].b < 3]
      CAS  | false | D[].a[?$$.c[0].b > 1 and $$.c[1].b < 3]
      CAS  | false | D[].a[?$$.c.b gt 1 and $$.c.x lt 9]
      CAS  | false | D[].a[?$$.s gt 'a' and $$.s lt 5]
      CAS  | false | D[].a[?$$.s gt true()]
      CAS  | false | D[].a[?$$.s le true()]
      CAS  | true  | D[].a[?$$.s eq true()]
      PATH | true  | delete json D[1].t[0].t[0]
      NAME | false | D[0].nowhere
      PATH | true  | D[-9].a.nowhere
      PATH | true  | D[1].t[0].t[1]
      NAME | true  | D[1].t[0].t
      PATH | true  | let $a := D[].a return $a.e
      PATH | true  | let $n := 'e' return D[].a.$n
      PATH | false | D
      PATH | false | D[]
      NAME | false | D[].a.nowhere
      """)
  @DisplayName("an index serves exactly the chains of steps and comparisons that QRY-940 lists")
  void theServedForms(final String index, final boolean isServed, final String query) {
    create(false, index);
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      final String type =
          QueryPlan.explain(query.replace("D", "jn:doc('d','r')"), store, context.getNodeStore()).indexType();
      assertEquals(isServed
          ? index
          : null, type, query);
    }
  }

  @Test
  @DisplayName("null is lower than every text, so a field that is null meets an upper bound")
  void nullIsLowerThanEveryText() {
    create(false, "CAS");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      assertEquals("\"x\" \"y\"", answer(indexed, context, "jn:doc('d','r')[].a[?$$.n lt 'z'].s"));
      assertEquals("\"x\" \"y\"", answer(indexed, context, "jn:doc('d','r')[].a[?$$.n <= 'k'].s"));
      assertEquals("\"y\"", answer(indexed, context, "jn:doc('d','r')[].a[?$$.n gt 'a'].s"));
    }
  }

  @ParameterizedTest(name = "DeweyIDs: {0}")
  @CsvSource({"true, 3 1 2", "false, 1 2 3"})
  @DisplayName("the order of the document with DeweyIDs, else the order in which the records came")
  void theOrderOfAnAnswer(final boolean deweyIDs, final String expected) {
    try (var database = open(deweyIDs);
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":{\"b\":1}},{\"a\":{\"b\":2}}]"),
          JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions("PATH"), writer);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":{\"b\":3}}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      assertEquals("3 1 2", answer(new CompileChain(), context, "jn:doc('d','r')[].a.b"));
      assertEquals(expected, answer(indexed, context, "jn:doc('d','r')[].a.b"));
    }
  }

  @Test
  @DisplayName("more elements than arrays, and the last array stands in front")
  void theOrderOfElements() {
    try (var database = open(true);
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":[1,2,3]},{\"a\":[4]}]"),
          JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions("PATH"), writer);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":[5,6,7]}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      assertEquals("5 6 7 1 2 3 4", answer(indexed, context, "jn:doc('d','r')[].a[]"));
    }
  }

  @ParameterizedTest(name = "{0}, DeweyIDs: {1}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      PATH | false | [].a.t                         | 5 [1] 6 | 5 [1] 6
      NAME | false | [].a.t                         | 5 [1] 6 | 5 [1] 6
      PATH | true  | [].k.n                         | 2 1     | 2 1
      PATH | false | [].k.n                         | 2 1     | 1 2
      CAS  | true  | [].k[?$$.s ge 'q'].n           | 2 1     | 2 1
      CAS  | false | [].k[?$$.s ge 'q'].n           | 2 1     | 1 2
      CAS  | false | [].f[?$$.s ge 'q'].n           | 7 8     | 7 8
      """)
  @DisplayName("one order for the answer, whatever the order of the entries in the index")
  void theOrderOfTheEntriesIsNotSeen(final String index, final boolean deweyIDs, final String path, final String scan,
      final String expected) {
    try (var database = open(deweyIDs);
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      // A list has its own path class, and with it its own entry in a path index.
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
          [{"a":{"t":5}},{"a":{"t":[1]}},{"a":{"t":6}},{"k":{"n":1,"s":"q"}},{"f":{"n":7}},{"f":{"n":8,"s":"q"}}]"""),
          JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(index), writer);
      writer.commit();
      // The first record holds the newest nodes, and the older one of the two records with "f" the newer
      // text.
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"k\":{\"n\":2,\"s\":\"q\"}}"),
          JsonNodeTrx.Commit.NO);
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      for (int record = 0; record < 5; record++) {
        writer.moveToRightSibling();
      }
      writer.moveToFirstChild();
      writer.insertObjectRecordAsLastChild("s", new StringValue("q"));
      writer.commit();
    }
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final String query = "jn:doc('d','r')" + path;
      assertEquals(index, QueryPlan.explain(query, store, context.getNodeStore()).indexType());
      assertEquals(scan, answer(new CompileChain(), context, query), "the scan");
      assertEquals(expected, answer(indexed, context, query), "the index");
    }
  }

  @Test
  @DisplayName("a missing database is the same error with and without the rewrite for an index")
  void aMissingDatabase() {
    create(false, "PATH");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final String query = "jn:doc('nowhere','r')[].a.b";
      final var scan = assertThrows(QueryException.class, () -> answer(new CompileChain(), context, query));
      final var index = assertThrows(QueryException.class, () -> answer(indexed, context, query));
      assertEquals(scan.getCode(), index.getCode());
      assertEquals(scan.getMessage(), index.getMessage());
    }
  }

  @Test
  @DisplayName("a position in front of its array is an error, also for a name that no path has")
  void aPositionInFrontOfItsArray() {
    create(false, "NAME");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var indexed = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final String query = "jn:doc('d','r')[-9].a.nowhere";
      final var scan = assertThrows(QueryException.class, () -> answer(new CompileChain(), context, query));
      final var index = assertThrows(QueryException.class, () -> answer(indexed, context, query));
      assertEquals(scan.getCode(), index.getCode());
    }
  }

  private static String answer(final CompileChain chain, final SirixQueryContext context, final String query) {
    final List<String> items = QryRows.unsortedTexts(new Query(chain, query).execute(context));
    return String.join(" ", items);
  }

  private Database<JsonResourceSession> open(final boolean deweyIDs) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("r").useDeweyIDs(deweyIDs).build());
    return database;
  }

  private void create(final boolean deweyIDs, final String index) {
    try (var database = open(deweyIDs);
        var session = database.beginResourceSession("r");
        var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), JsonNodeTrx.Commit.NO);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(definitions(index), writer);
      writer.commit();
    }
  }

  private static Set<IndexDef> definitions(final String index) {
    return switch (index) {
      case "CAS" -> Set.of(IndexDefs.createCASIdxDef(false, Type.INR,
          // Only the numbers: an index that lacks a value leaves its filters to the scan.
          Set.of(parse("/[]/a/c/b", PathParser.Type.JSON), parse("/[]/a/[]/c/b", PathParser.Type.JSON),
              parse("/[]/a/c/[]/b", PathParser.Type.JSON)),
          0, IndexDef.DbType.JSON), IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 1, IndexDef.DbType.JSON),
          IndexDefs.createCASIdxDef(false, Type.BOOL, Set.of(), 2, IndexDef.DbType.JSON));
      case "PATH" -> Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON));
      default -> Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON));
    };
  }
}
