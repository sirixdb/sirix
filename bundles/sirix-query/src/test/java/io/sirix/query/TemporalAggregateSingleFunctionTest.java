package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A request for one function of one value field gets that answer from the stored aggregate,
 * whatever other fields and functions the aggregate keeps (FMT-605).
 */
final class TemporalAggregateSingleFunctionTest {
  @TempDir
  File directory;

  @ParameterizedTest(name = "{0} of {1}")
  @CsvSource(delimiter = '|',
      value = {"count | a | 2 | 1", "count | b | 1 | 2", "count | c | 3 | 0", "sum | a | 8 | 4", "sum | b | 10 | 50",
          "min | a | 3 | 4", "min | b | 10 | 20", "max | a | 5 | 4", "max | b | 10 | 30", "max | c | 300 | null"})
  @Verifies("FMT-605")
  void oneFunctionOfOneField(final String function, final String field, final String first, final String second)
      throws Exception {
    check(function, field, "", true, first, second);
  }

  /** QRY-940: a query sees the first of two members of one name, the aggregates have both. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      `"a":1,"a":900`   | false | 5
      `"a":1,"lo":"2024-01-02T00:00:00Z"` | false | 5
      `"a":1,"foreign":1,"foreign":2` | true  | 5
      """)
  @Verifies("QRY-940")
  void aRepeatedProjectedNameIsLeftToTheScan(final String members, final boolean isServed, final String second)
      throws Exception {
    check("sum", "a", members, isServed, "8", second);
  }

  /** The field is there once in such a record, but inside a member that a query does not see. */
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      `"n":{"x":1},"n":{"d":900}` | false | 6
      `"n":{"d":1}`               | true  | 7
      """)
  @Verifies("QRY-940")
  void aFieldBelowARepeatedNameIsLeftToTheScan(final String members, final boolean isServed, final String second)
      throws Exception {
    check("sum", "n.d", members, isServed, "7", second);
  }

  private void check(final String function, final String field, final String members, final boolean isServed,
      final String first, final String second) throws Exception {
    build(members);
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      TemporalAggregateTestSupport.await(context);
      final String query =
          """
              for $r in jn:open-bitemporal('single','records',xs:dateTime('2024-02-01T00:00:00Z'),xs:dateTime('2024-03-01T00:00:00Z'))
              let $g := $r.g, $v := $r.FIELD
              group by $g
              let $x := FUNCTION($v)
              order by $g
              return {"g":$g,"x":$x}
              """.replace(
              "FIELD", field).replace("FUNCTION", function);
      final long served = TemporalAggregateRoute.servedCount();
      final String answer = run(chain, context, query);
      assertEquals(served + (isServed
          ? 1
          : 0), TemporalAggregateRoute.servedCount());
      assertEquals("{\"g\":1,\"x\":" + first + "} {\"g\":2,\"x\":" + second + "}", answer);
      assertEquals(run(generic, context, query), answer);
    }
  }

  /** @param members of a third record in the group 2, or empty */
  private void build(final String members) {
    final var path = directory.toPath().resolve("single");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("records")
                                                   .validTimePaths("lo", "hi")
                                                   .customCommitTimestamps(true)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("records");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final String time = ",\"lo\":\"2024-01-01T00:00:00Z\",\"hi\":\"2024-06-01T00:00:00Z\"}";
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"g\":1,\"n\":{\"d\":7},\"a\":3,\"b\":10,\"c\":100" + time
                + ",{\"g\":1,\"a\":5,\"c\":200" + time + ",{\"g\":1,\"c\":300" + time
                + ",{\"g\":2,\"n\":{\"d\":6},\"a\":4,\"b\":20" + time + ",{\"g\":2,\"b\":30" + time + (members.isEmpty()
                    ? ""
                    : ",{\"g\":2," + members + time)
                + "]"),
            JsonNodeTrx.Commit.NO);
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, "single");
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(Set.of(IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
            List.of(Path.parse("/[]/g", PathParser.Type.JSON), Path.parse("/[]/a", PathParser.Type.JSON),
                Path.parse("/[]/b", PathParser.Type.JSON), Path.parse("/[]/c", PathParser.Type.JSON),
                Path.parse("/[]/lo", PathParser.Type.JSON), Path.parse("/[]/hi", PathParser.Type.JSON),
                Path.parse("/[]/n/d", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.LON, Type.LON, Type.STR, Type.STR, Type.LON), 0, IndexDef.DbType.JSON)),
            writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("g"), List.of("count(a)", "sum(a)",
            "min(a)", "max(a)", "count(b)", "sum(b)", "min(b)", "max(b)", "count(c)", "max(c)", "sum(n.d)"));
        writer.commit("single", Instant.parse("2024-01-15T00:00:00Z"));
      }
    }
    Databases.clearGlobalCaches();
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, printer);
    }
    return out.toString(StandardCharsets.UTF_8);
  }
}
