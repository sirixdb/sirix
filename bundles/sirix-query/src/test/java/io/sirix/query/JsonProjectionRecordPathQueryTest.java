package io.sirix.query;

import com.google.gson.stream.JsonReader;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.ProjectionSpec;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.Tuple;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record path of a JSON projection ends in an array. The query functions and a definition that
 * is given before a load refuse every other path before anything is written, and a query over a
 * place that holds something else in some revision has the answer of the document.
 */
@Isolated
@Verifies("TXN-914")
class JsonProjectionRecordPathQueryTest {

  private static final String DOCUMENT =
      "{\"a\":[{\"v\":1,\"b\":[{\"v\":2}]},{\"v\":3,\"b\":{\"v\":4}}],\"c\":{\"v\":5,\"b\":[{\"v\":6}]}}";

  private static String refusal(final String path) {
    return "The record path '" + path + "' of a JSON projection index must end in an array, because the rows are the "
        + "elements of an array, for example '/[]' or '/records/[]'.";
  }

  private static BasicJsonDBStore store(final Path directory) {
    return BasicJsonDBStore.newBuilder().location(directory).build();
  }

  private static String evaluate(final BasicJsonDBStore store, final String query) {
    try (final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      return evaluate(chain, context, query);
    }
  }

  private static String evaluate(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final var text = new StringWriter();
    try (final var out = new PrintWriter(text)) {
      new Query(chain, query).serialize(context, out);
    }
    return text.toString();
  }

  /**
   * Every file below the directory; the lock file names the process that opened the database last.
   */
  private static Map<String, String> stored(final Path directory) throws IOException {
    final Map<String, String> files = new TreeMap<>();
    try (Stream<Path> entries = Files.walk(directory)) {
      for (final Path entry : entries.filter(path -> !path.endsWith(".lock")).toList()) {
        files.put(directory.relativize(entry).toString(), Files.isDirectory(entry)
            ? "directory"
            : HexFormat.of().formatHex(Files.readAllBytes(entry)));
      }
    }
    return files;
  }

  @ParameterizedTest
  @ValueSource(strings = {"", ",('long')", ",('long'),('%s/v')"})
  void theQueryFunctionRefusesTheDefinition(final String more, @TempDir final Path directory) throws IOException {
    try (final var store = store(directory)) {
      store.create("db", "data", DOCUMENT);
    }
    final var before = stored(directory);
    for (final String path : List.of("/", "/a", "/a/", "/c", "/a/[]/b", "//b", "/c/b/[]/v")) {
      final String field = path.endsWith("/")
          ? ""
          : path;
      try (final var store = store(directory)) {
        final var refused = assertThrows(QueryException.class,
            () -> evaluate(store, "let $d := jn:doc('db','data') return jn:create-projection-index($d,'" + path + "',('"
                + field + "/v')" + more.formatted(field) + ")"));
        assertTrue(refused.getMessage().contains(refusal(path)), refused.getMessage());
        try (final var session = ((JsonDBCollection) store.lookup("db")).getDatabase().beginResourceSession("data")) {
          assertTrue(session.getNodeTrx().isEmpty(), "no write transaction is left behind");
        }
      }
      assertEquals(before, stored(directory), path);
    }
  }

  /**
   * A member with the empty name is a member like any other, in front of the array and as the last
   * step.
   */
  @Test
  void theArrayOfAMemberWithTheEmptyNameIsARecordPath(@TempDir final Path directory) {
    try (final var store = store(directory)) {
      store.create("db", "data", "{\"\":[{\"v\":1,\"\":5},{\"v\":2,\"\":6}],\"a\":[{\"v\":9}],\"v\":9}");
      evaluate(store, "let $d := jn:doc('db','data') let $i := jn:create-projection-index($d,'/.\"\"/[]',"
          + "('/.\"\"/[]/v','/.\"\"/[]/'),('long','long')) return sdb:commit($d)");
    }
    final long served = SirixVectorizedExecutor.projectionAggregatesServed();
    try (final var store = store(directory)) {
      assertEquals("3", evaluate(store, "sum(for $r in jn:doc('db','data').\"\"[] return $r.v)"));
      assertEquals("11", evaluate(store, "sum(for $r in jn:doc('db','data').\"\"[] return $r.\"\")"));
    }
    assertEquals(served + 2, SirixVectorizedExecutor.projectionAggregatesServed(), "both are read from the index");
  }

  /** The function also works on the transaction that is open: what it holds is not lost. */
  @Test
  void anOpenTransactionKeepsItsChanges(@TempDir final Path directory) {
    try (final var store = store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      final var collection = store.create("db", "data", DOCUMENT);
      try (final JsonResourceSession session = collection.getDatabase().beginResourceSession("data");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        writer.setObjectKeyName("renamed");
        assertThrows(QueryException.class, () -> evaluate(chain, context,
            "let $d := jn:doc('db','data') return jn:create-projection-index($d,'/c',('/c/v'),('long'))"));
        assertFalse(writer.isClosed());
        writer.commit();
        assertEquals(0, session.getRtxIndexController(2).getIndexes().getNrOfIndexDefsWithType(IndexType.PROJECTION));
      }
      assertEquals("1", evaluate(chain, context, "jn:doc('db','data').renamed[0].v"));
    }
  }

  @Test
  void aDefinitionGivenBeforeTheLoadIsRefused(@TempDir final Path directory) throws IOException {
    for (final String path : List.of("/", "/a", "/a/", "/a/[]/b", "//b")) {
      try (final var store = store(directory)) {
        final var before = stored(directory);
        final List<String> fields = List.of("/a/v");
        final List<String> types = List.of("long");
        final var reader = new JsonReader(new StringReader(DOCUMENT));
        assertEquals(refusal(path), assertThrows(IllegalArgumentException.class,
            () -> store.create("db", "data", reader, new ProjectionSpec(path, fields, types))).getMessage());
        assertEquals(refusal(path), assertThrows(IllegalArgumentException.class,
            () -> new ProjectionSpec(path, fields, types, 9L)).getMessage());
        assertEquals(refusal(path), assertThrows(IllegalArgumentException.class,
            () -> new ProjectionSpec(path, fields, types, new ProjectionSortedSpec(List.of(0)))).getMessage());
        assertNull(store.lookup("db"));
        assertEquals(before, stored(directory));
      }
    }
  }

  @Provide
  Arbitrary<String> refusedPaths() {
    final Arbitrary<String> steps = Arbitraries.of("/a", "/b", "/c", "/v", "//b", "//v", "/[]", "//[]");
    final Arbitrary<String> names = Arbitraries.of("/a", "/b", "/c", "/v", "//b", "//v");
    return steps.list().ofMaxSize(4).flatMap(front -> names.map(last -> String.join("", front) + last));
  }

  @Tag("benchmark")
  @Property(tries = 60, seed = "42")
  void aRefusedDefinitionLeavesTheStoreUnchangedByteForByte(@ForAll("refusedPaths") final String path,
      @ForAll final boolean typed, @ForAll final boolean older) throws IOException {
    final Path directory = Files.createTempDirectory("refused-projection");
    try {
      try (final var store = store(directory)) {
        store.create("db", "data", DOCUMENT);
        evaluate(store, "let $d := jn:doc('db','data') let $i := jn:create-projection-index($d,'/a/[]',('/a/[]/v'),"
            + "('long')) return sdb:commit($d)");
      }
      final var before = stored(directory);
      try (final var store = store(directory)) {
        assertThrows(QueryException.class, () -> evaluate(store, "let $d := jn:doc('db','data'" + (older
            ? ",1"
            : "") + ") let $i := jn:create-projection-index($d,'" + path + "',('" + path + "/w')"
            + (typed
                ? ",('string')"
                : "")
            + ") return sdb:commit($d)"));
      }
      assertEquals(before, stored(directory), path);
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  /**
   * The array at the record path gives way to something else and comes back: a commit never fails.
   */
  @Test
  void aQueryReadsTheDocumentWhereThereIsNoArray(@TempDir final Path directory) {
    final List<String> places = List.of("[{\"v\":1},{\"v\":2}]", "{\"v\":7}", "\"text\"", "null", "[]", "[{\"v\":3}]",
        "{\"v\":[{\"v\":8}]}", "[[{\"v\":4}],{\"v\":5}]", "true");
    try (final var store = store(directory)) {
      store.create("db", "data", "{\"a\":" + places.getFirst() + "}");
      evaluate(store, "let $d := jn:doc('db','data') let $i := jn:create-projection-index($d,'/a/[]',('/a/[]/v'),"
          + "('long')) return sdb:commit($d)");
    }
    try (final var database = Databases.openJsonDatabase(directory.resolve("db"));
        final var session = database.beginResourceSession("data")) {
      for (final String place : places.subList(1, places.size())) {
        JsonNewVersion.store(session, "{\"a\":" + place + "}");
      }
      assertEquals(places.size() + 1, session.getMostRecentRevisionNumber());
    }
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    final List<String> sums = List.of("3", "3", "0", "0", "0", "0", "3", "0", "5", "0");
    final long served = SirixVectorizedExecutor.projectionAggregatesServed();
    try (final var store = store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store);
        final var document = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      for (int revision = 1; revision <= sums.size(); revision++) {
        final String source = "jn:doc('db','data'," + revision + ").a[]";
        assertEquals(sums.get(revision - 1), evaluate(chain, context, "sum(for $r in " + source + " return $r.v)"),
            "revision " + revision);
        for (final String query : List.of("count(" + source + ")", "sum(for $r in " + source + " return $r.v)",
            "count(for $r in " + source + " where $r.v > 1 return $r)", "for $r in " + source + " return {\"v\":$r.v}",
            "for $r in " + source + " return $r")) {
          assertEquals(answer(document, context, query), answer(chain, context, query), query);
        }
      }
    }
    assertTrue(SirixVectorizedExecutor.projectionAggregatesServed() > served, "the arrays are read from the index");
  }

  /**
   * What stands at a place: an array with records, an object with the same fields, or something else.
   */
  private static Arbitrary<String> places(final int depth) {
    final Arbitrary<String> fields = Arbitraries.of("\"v\":1", "\"v\":2", "\"w\":3", "\"v\":4,\"w\":5");
    final Arbitrary<String> records = depth == 0
        ? fields.map(text -> "{" + text + "}")
        : Combinators.combine(fields, places(depth - 1)).as((text, below) -> "{" + text + ",\"b\":" + below + "}");
    return Arbitraries.frequencyOf(
        Tuple.of(4, records.list().ofMaxSize(3).map(elements -> "[" + String.join(",", elements) + "]")),
        Tuple.of(4, records), Tuple.of(1, Arbitraries.of("null", "7", "\"text\"", "[1,null]")));
  }

  /** One document has both kinds at the place: only the elements of the array are selected. */
  @Test
  void theFieldsOfAnObjectAreNotThoseOfAnArraysElements(@TempDir final Path directory) {
    try (final var store = store(directory);
        final var context = SirixQueryContext.createWithJsonStore(store);
        final var chain = SirixCompileChain.createWithJsonStore(store)) {
      store.create("object", "data", "{\"a\":{\"v\":7,\"w\":8},\"v\":1}");
      store.create("both", "data", "{\"a\":[{\"b\":{\"v\":7}},{\"b\":[{\"v\":2},{\"w\":3}]}],\"b\":[{\"v\":1}]}");
      store.create("other", "data", "{\"a\":[{\"b\":{\"v\":7}},{\"b\":[{\"w\":3}]}],\"b\":[{\"v\":1}]}");
      store.create("nested", "data", "[[{\"v\":4}],[{\"v\":5},6]]");
      store.create("deep", "data", "{\"a\":[[{\"v\":4}],[{\"v\":5},6]],\"v\":1}");
      store.create("unnamed", "data", "{\"\":[{\"v\":1},{\"v\":2}],\"a\":{\"\":{\"v\":7}},\"v\":1}");
      for (final String[] expected : new String[][] {{"object", ".a[]", "0", "0"}, {"both", ".a[].b[]", "2", "1"},
          {"other", ".a[].b[]", "0", "0"}, {"both", ".b[]", "1", "0"}, {"deep", ".a[][]", "9", "2"},
          {"nested", "[][]", "9", "2"}, {"object", ".a[][]", "0", "0"}, {"other", ".a[][]", "0", "0"},
          {"unnamed", ".\"\"[]", "3", "1"}, {"unnamed", ".a.\"\"[]", "0", "0"}, {"unnamed", ".a[]", "0", "0"}}) {
        final String source = "for $r in jn:doc('" + expected[0] + "','data')" + expected[1];
        assertEquals(expected[2], evaluate(chain, context, "sum(" + source + " return $r.v)"), source);
        assertEquals(expected[3], evaluate(chain, context, "count(" + source + " where $r.v > 1 return $r)"), source);
        assertEquals(expected[2], evaluate(chain, context, "sum(" + source + " where $r.v > 0 return $r.v)"), source);
      }
    }
  }

  @Provide
  Arbitrary<List<String>> placeHistories() {
    return Combinators.combine(places(1), Arbitraries.of(",\"v\":9", ",\"b\":[{\"v\":9}]", ""))
                      .as((place, beside) -> "{\"a\":" + place + beside + "}")
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(3);
  }

  /** Each answer is that of the walk over the document, whether an index covers the source or not. */
  @Tag("benchmark")
  @Property(tries = 120, seed = "43")
  void everyAnswerIsThatOfTheDocument(@ForAll("placeHistories") final List<String> versions,
      @ForAll final boolean indexed) throws IOException {
    final Path directory = Files.createTempDirectory("record-path-answers");
    try {
      try (final var store = store(directory)) {
        store.create("db", "data", versions.getFirst());
        if (indexed) {
          evaluate(store,
              "let $d := jn:doc('db','data') let $i := jn:create-projection-index($d,'/a/[]',"
                  + "('/a/[]/v','/a/[]/w'),('long','long')) let $j := jn:create-projection-index($d,'/a/[]/b/[]',"
                  + "('/a/[]/b/[]/v'),('long')) return sdb:commit($d)");
        }
      }
      final int latest;
      try (final var database = Databases.openJsonDatabase(directory.resolve("db"));
          final var session = database.beginResourceSession("data")) {
        for (final String version : versions.subList(1, versions.size())) {
          JsonNewVersion.store(session, version);
        }
        latest = session.getMostRecentRevisionNumber();
      }
      ProjectionIndexRegistry.clear();
      ProjectionIndexCatalog.clearCache();
      try (final var store = store(directory);
          final var context = SirixQueryContext.createWithJsonStore(store);
          final var chain = SirixCompileChain.createWithJsonStore(store);
          final var document = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        for (int revision = 1; revision <= latest; revision++) {
          for (final String place : List.of(".a[]", ".a[].b[]", "[]", ".b[]")) {
            final String source = "for $r in jn:doc('db','data'," + revision + ")" + place;
            for (final String query : List.of("sum(" + source + " return $r.v)", "max(" + source + " return $r.w)",
                "count(" + source + " where $r.v > 1 return $r)", "sum(" + source + " where $r.w > 3 return $r.v)",
                source + " let $v := $r.v group by $v order by $v return {\"v\":$v,\"n\":count($r)}")) {
              assertEquals(answer(document, context, query), answer(chain, context, query),
                  () -> versions + " " + query);
            }
          }
        }
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static String answer(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    try {
      return evaluate(chain, context, query);
    } catch (final QueryException refused) {
      return "error " + refused.getCode();
    }
  }
}
