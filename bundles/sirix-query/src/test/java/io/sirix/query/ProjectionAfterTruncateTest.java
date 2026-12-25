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
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A revision number that a truncate freed and a commit used again answers with its new content. */
final class ProjectionAfterTruncateTest {
  @TempDir
  File directory;

  @Test
  void aReissuedRevisionIsNotAnsweredFromTheProjectionOfTheDiscardedOne() throws Exception {
    final var path = directory.toPath().resolve("truncated");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("rows").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("rows");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"k\":\"a\",\"v\":1},{\"k\":\"b\",\"v\":2}]"), JsonNodeTrx.Commit.NO);
        session.<JsonIndexController>getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
                   List.of(Path.parse("/[]/k", PathParser.Type.JSON), Path.parse("/[]/v", PathParser.Type.JSON)),
                   List.of(Type.STR, Type.LON), 0, IndexDef.DbType.JSON)), writer);
        writer.commit();
      }
      setLastValue(database, 20);
    }
    assertEquals("{\"k\":\"a\",\"s\":1} {\"k\":\"b\",\"s\":20}", sums());
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      try (JsonResourceSession session = database.beginResourceSession("rows");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(1);
        writer.rollback();
      }
      setLastValue(database, 300);
    }
    assertEquals("{\"k\":\"a\",\"s\":1} {\"k\":\"b\",\"s\":300}", sums());
  }

  private static void setLastValue(final Database<JsonResourceSession> database, final int value) {
    try (JsonResourceSession session = database.beginResourceSession("rows");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToLastChild();
      writer.moveToLastChild();
      writer.setNumberValue(value);
      writer.commit();
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  private String sums() throws Exception {
    final long served = ProjectionIndexCatalog.servedCount();
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, "for $r in jn:doc('truncated','rows',2)[] let $k := $r.k, $v := $r.v group by $k "
          + "let $s := sum($v) order by $k return {\"k\":$k,\"s\":$s}").serialize(context, printer);
    }
    assertTrue(ProjectionIndexCatalog.servedCount() > served, "The projection must answer");
    return out.toString(StandardCharsets.UTF_8);
  }
}
