package io.sirix.index.aggregate;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.AggregateKernelTestSupport;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The group keys an aggregate stores for grouping columns of every servable type (FMT-603). */
final class TemporalAggregateGroupColumnsTest {
  @TempDir
  File directory;

  @Test
  @Verifies("FMT-603")
  void everyColumnTypeHasItsItemInTheStoredKey() {
    final Map<String, Long> heads = new HashMap<>();
    final long unsupported = build("""
        [{"n":-1,"s":"b","t":true,"v":1,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"},
         {"n":-1,"s":"b","t":false,"v":2,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"},
         {"n":256,"s":"\u00e9","t":true,"v":3,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"},
         {"n":-1,"s":"b","t":true,"v":4,"lo":"2024-01-01T00:00:00Z","hi":"2024-03-01T00:00:00Z"},
         {"s":"","v":5,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"}]
        """, heads);
    assertEquals(0, unsupported);
    assertEquals(Map.of("01" + "3fff" + "810162" + "05", 2L, "01" + "3fff" + "810162" + "04", 1L,
        "01" + "420100" + "8102c3a9" + "05", 1L, "01" + "00" + "80" + "00", 1L), heads);
  }

  /** The value would read as missing, and the record would count in a group it is not in. */
  @Test
  @Verifies("FMT-603")
  void aGroupValueOfAnotherTypeIsNotServable() {
    final Map<String, Long> heads = new HashMap<>();
    final long unsupported = build("""
        [{"n":1,"s":"b","t":"yes","v":1,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"},
         {"n":1,"s":"b","t":true,"v":2,"lo":"2024-01-01T00:00:00Z","hi":"2024-02-01T00:00:00Z"}]
        """, heads);
    assertEquals(1, unsupported);
    assertEquals(Map.of("01" + "4101" + "810162" + "05", 1L), heads);
  }

  /**
   * Stores the records, collects the rows of every group by its key, and returns the unsupported
   * rows.
   */
  private long build(final String records, final Map<String, Long> heads) {
    final var path = directory.toPath().resolve("groups");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(AggregateKernelTestSupport.newBuilder("records").validTimePaths("lo", "hi").build());
      try (JsonResourceSession session = database.beginResourceSession("records")) {
        final IndexDef aggregate;
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records), JsonNodeTrx.Commit.NO);
          final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
          controller.createIndexes(
              Set.of(IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
                  List.of(path("n"), path("s"), path("t"), path("v"), path("lo"), path("hi")),
                  List.of(Type.LON, Type.STR, Type.BOOL, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON)),
              writer);
          aggregate = TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("n", "s", "t"),
              List.of("sum(v)"));
          writer.commit();
        }
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
            TemporalAggregateStorage.Reader storage =
                new TemporalAggregateStorage.Reader(reader.getStorageEngineReader(), aggregate.getID())) {
          storage.groups(Long.MAX_VALUE, (key, head) -> heads.put(HexFormat.of().formatHex(key), head.rows()));
          return TemporalAggregateIndexes.header(
              Objects.requireNonNull(storage.get(TemporalAggregateIndexes.headerKey()))).unsupportedRows();
        }
      }
    }
  }

  private static Path<QNm> path(final String field) {
    return Path.parse("/[]/" + field, PathParser.Type.JSON);
  }
}
