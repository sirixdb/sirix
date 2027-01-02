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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Groups of every key type return their values from the stored aggregate (FMT-603, FMT-605). */
final class TemporalAggregateGroupTypesTest {
  private static final String QUERY =
      """
          for $r in jn:open-bitemporal('types','records',xs:dateTime('2024-02-01T00:00:00Z'),xs:dateTime('2024-03-01T00:00:00Z'))
          let $i := $r.i, $s := $r.s, $b := $r.b, $v := $r.v
          group by $i, $s, $b
          let $n := count($v), $sum := sum($v)
          order by $i, $s, $b
          return {"i":$i,"s":$s,"b":$b,"n":$n,"sum":$sum}
          """;

  @TempDir
  File directory;

  @Test
  @Verifies("FMT-603")
  @Verifies("FMT-605")
  void groupsOfEveryTypeReturnTheirValues() throws Exception {
    build("{\"v\":16");
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      TemporalAggregateTestSupport.await(context);
      final String expected = run(generic, context, QUERY);
      final long served = TemporalAggregateRoute.servedCount();
      final String answer = run(chain, context, QUERY);
      assertEquals(served + 1, TemporalAggregateRoute.servedCount());
      assertEquals(expected, answer);
      for (final String row : List.of("{\"i\":-300,\"s\":\"\u00e9\u6f22\",\"b\":true,\"n\":2,\"sum\":3}",
          "{\"i\":-300,\"s\":\"\u00e9\u6f22\",\"b\":false,\"n\":1,\"sum\":4}",
          "{\"i\":9223372036854775807,\"s\":\"\",\"b\":true,\"n\":1,\"sum\":8}")) {
        assertTrue(answer.contains(row), answer);
      }
    }
  }

  @Test
  @Verifies("QRY-940")
  void aRepeatedFieldIsLeftToTheScan() throws Exception {
    build("{\"i\":1,\"s\":\"r\",\"b\":true,\"v\":32,\"v\":64");
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      TemporalAggregateTestSupport.await(context);
      final long served = TemporalAggregateRoute.servedCount();
      final String answer = run(chain, context, QUERY);
      assertEquals(served, TemporalAggregateRoute.servedCount());
      assertEquals(run(generic, context, QUERY), answer);
      assertTrue(answer.contains("{\"i\":1,\"s\":\"r\",\"b\":true,\"n\":1,\"sum\":32}"), answer);
    }
  }

  /** @param lastRecord the last record without its valid time and its end */
  private void build(final String lastRecord) {
    final var path = directory.toPath().resolve("types");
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
            JsonShredder.createStringReader("[{\"i\":-300,\"s\":\"\u00e9\u6f22\",\"b\":true,\"v\":1" + time
                + ",{\"i\":-300,\"s\":\"\u00e9\u6f22\",\"b\":true,\"v\":2" + time
                + ",{\"i\":-300,\"s\":\"\u00e9\u6f22\",\"b\":false,\"v\":4" + time
                + ",{\"i\":9223372036854775807,\"s\":\"\",\"b\":true,\"v\":8" + time + "," + lastRecord + time + "]"),
            JsonNodeTrx.Commit.NO);
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, "types");
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(
            Set.of(IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
                List.of(Path.parse("/[]/i", PathParser.Type.JSON), Path.parse("/[]/s", PathParser.Type.JSON),
                    Path.parse("/[]/b", PathParser.Type.JSON), Path.parse("/[]/v", PathParser.Type.JSON),
                    Path.parse("/[]/lo", PathParser.Type.JSON), Path.parse("/[]/hi", PathParser.Type.JSON)),
                List.of(Type.LON, Type.STR, Type.BOOL, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON)),
            writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("i", "s", "b"),
            List.of("count(v)", "sum(v)"));
        writer.commit("types", Instant.parse("2024-01-15T00:00:00Z"));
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
