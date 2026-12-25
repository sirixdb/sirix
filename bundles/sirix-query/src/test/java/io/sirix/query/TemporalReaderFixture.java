package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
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
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;

/**
 * Database {@code t} with three resources of the same rows, for the QRY-804 tests: {@code rows} has
 * valid time, its interval index and a projection; {@code sums} has a maintained temporal aggregate
 * too; {@code plain} has no valid-time configuration, so every bitemporal opener refuses it.
 */
final class TemporalReaderFixture {

  static final String TX = "xs:dateTime('2024-02-01T00:00:00Z')";
  static final String VALID = "xs:dateTime('2024-03-01T00:00:00Z')";
  static final Instant COMMITTED = Instant.parse("2024-01-15T00:00:00Z");

  private static final String ROWS = """
      [{"id":1,"g":0,"v":7,"vf":"2024-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"},
       {"id":2,"g":0,"v":2,"vf":"2024-01-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"},
       {"id":3,"g":1,"v":5,"vf":"2024-06-01T00:00:00Z","vt":"2025-01-01T00:00:00Z"}]
      """;

  private TemporalReaderFixture() {}

  static void create(final Path directory) throws Exception {
    final Path databasePath = directory.resolve("t");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      for (final String resource : new String[] {"rows", "sums", "plain"}) {
        final ResourceConfiguration.Builder builder =
            ResourceConfiguration.newBuilder(resource).customCommitTimestamps(true).buildPathSummary(true);
        if (!"plain".equals(resource)) {
          builder.validTimePaths("vf", "vt");
        }
        database.createResource(builder.build());
        try (JsonResourceSession session = database.beginResourceSession(resource);
            JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(ROWS), JsonNodeTrx.Commit.NO);
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          if (!"plain".equals(resource)) {
            index(session, writer, "sums".equals(resource));
          }
          writer.commit("rows", COMMITTED);
          if ("sums".equals(resource)) {
            DerivedIndexTestSupport.await(session);
          }
        }
      }
    }
  }

  private static void index(final JsonResourceSession session, final JsonNodeTrx writer, final boolean aggregate) {
    ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, "t");
    final IndexDef projection = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
        List.of(path("id"), path("g"), path("v"), path("vf"), path("vt")),
        List.of(Type.LON, Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
    final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
    controller.createIndexes(Set.of(projection), writer);
    if (aggregate) {
      TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("g"), List.of("count(*)", "sum(v)"));
    }
  }

  private static io.brackit.query.util.path.Path<QNm> path(final String field) {
    return parse("/[]/" + field, PathParser.Type.JSON);
  }

  static BasicJsonDBStore store(final Path directory) {
    return BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
  }

  static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query)
      throws Exception {
    try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8).trim();
    }
  }
}
