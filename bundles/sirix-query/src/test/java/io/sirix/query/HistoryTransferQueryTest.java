package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.transfer.HistoryExport;
import io.sirix.transfer.HistoryImport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every query of every revision has the same answer in an imported copy, with the indexes and with
 * scans, and the copy's temporal aggregate serves again (FMT-703, FMT-704).
 */
@Isolated // TemporalAggregateRoute.servedCount() is process-wide.
@Verifies("FMT-703")
@Verifies("FMT-704")
final class HistoryTransferQueryTest {

  private static final String DATABASE = "db";
  private static final String RESOURCE = "records";
  private static final int REVISIONS = 4;
  private static final String POINT = "2024-06-01T00:00:00Z";

  /**
   * {@code DOC} stands for the document of a revision, {@code DB} for the database, {@code REV} for
   * the revision.
   */
  private static final List<String> QUERIES = List.of("DOC", "count(DOC[])", "sum(DOC[].n)",
      "for $r in DOC[] where $r.g eq 1 return $r.n", "for $r in DOC[] where $r.t eq 'x' return sdb:nodekey($r)",
      "for $r in DOC[] let $g := $r.t group by $g order by $g return {\"t\":$g,\"n\":sum($r.n),\"m\":min($r.n)}",
      "for $r in DOC[] order by $r.n descending return $r.n", "sdb:timestamp(DOC)", "sdb:author-name(DOC)",
      "sdb:author-id(DOC)", "sdb:most-recent-revision(DOC)", "sdb:revision(DOC)",
      "for $r in DOC[] return sdb:item-history($r)", "for $r in DOC[] return sdb:descendant-count($r)",
      "jn:previous(DOC)", "jn:next(DOC)", "jn:all-times(DOC)", "jn:past(DOC)", "jn:future(DOC)",
      "jn:diff('DB','records',REV,4)", "jn:valid-at('DB','records',xs:dateTime('" + POINT + "'))",
      "jn:open-bitemporal('DB','records',sdb:timestamp(DOC),xs:dateTime('" + POINT + "'))",
      "jn:open('DB','records',sdb:timestamp(DOC))");

  @TempDir
  Path directory;

  /** Two stores with a database of the same name, because an answer can name the database. */
  private Path source;
  private Path copy;

  @BeforeEach
  void transfer() throws IOException {
    source = Files.createDirectories(directory.resolve("source"));
    copy = Files.createDirectories(directory.resolve("copy"));
    create(source.resolve(DATABASE));
    final var export = new ByteArrayOutputStream();
    try (var database = Databases.openJsonDatabase(source.resolve(DATABASE))) {
      new HistoryExport(database).write(export);
    }
    new HistoryImport(new ByteArrayInputStream(export.toByteArray())).into(copy.resolve(DATABASE));
    Databases.clearGlobalCaches();
  }

  private static void create(final Path path) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("lo", "hi")
                                                   .customCommitTimestamps(true)
                                                   .storeNodeHistory(true)
                                                   .buildPathStatistics(true)
                                                   .build());
      try (var session = database.beginResourceSession(RESOURCE); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
            [{"g":1,"n":10,"t":"x","lo":"2024-01-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"},
             {"g":1,"n":30,"t":"y","lo":"2024-01-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"},
             {"g":2,"n":-7,"t":"x","lo":"2024-07-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"}]
            """), JsonNodeTrx.Commit.NO);
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, DATABASE);
        final var root = parse("/[]", PathParser.Type.JSON);
        final IndexDef projection = IndexDefs.createProjectionIdxDef(root,
            List.of(parse("/[]/g", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON),
                parse("/[]/lo", PathParser.Type.JSON), parse("/[]/hi", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(Set
                                    .of(projection,
                                        IndexDefs.createCASIdxDef(false, Type.STR,
                                            Set.of(parse("/[]/t", PathParser.Type.JSON)), 5, IndexDef.DbType.JSON)),
            writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("g"),
            List.of("count(*)", "sum(n)", "min(n)", "max(n)"));
        writer.commit("initial", Instant.parse("2024-01-15T00:00:00Z"));
        DerivedIndexTestSupport.await(session);
        writer.moveTo(4);
        writer.setNumberValue(200);
        writer.commit("changed", Instant.parse("2024-02-15T00:00:00Z"));
        writer.moveTo(1);
        writer.insertSubtreeAsLastChild(
            JsonShredder.createStringReader(
                "{\"g\":3,\"n\":5,\"t\":\"z\",\"lo\":\"2024-02-01T00:00:00Z\",\"hi\":\"2024-12-01T00:00:00Z\"}"),
            JsonNodeTrx.Commit.NO);
        writer.commit("added", Instant.parse("2024-03-15T00:00:00Z"));
        writer.moveTo(8);
        writer.remove();
        writer.commit("removed", Instant.parse("2024-04-15T00:00:00Z"));
        DerivedIndexTestSupport.await(session);
      }
    }
  }

  @Test
  void everyQueryOfEveryRevisionHasTheSameAnswer() throws Exception {
    final Set<String> silent = new HashSet<>(QUERIES);
    try (var original = new Shell(source); var imported = new Shell(copy)) {
      for (int revision = 1; revision <= REVISIONS; revision++) {
        for (final String query : QUERIES) {
          if (query.startsWith("jn:diff") && revision == REVISIONS) {
            continue; // Two revisions are needed.
          }
          final String text = text(query, revision);
          final String expected = original.scan(text);
          assertEquals(expected, imported.scan(text), text);
          if (!expected.isEmpty()) {
            silent.remove(query);
          }
          assertEquals(original.indexed(text), imported.indexed(text), text + " with indexes");
        }
        final String aggregate = aggregate(revision);
        final String scanned = original.scan(aggregate);
        assertTrue(scanned.contains("\"g\":"), scanned);
        final long before = TemporalAggregateRoute.servedCount();
        assertEquals(scanned, imported.indexed(aggregate));
        assertEquals(before + 1, TemporalAggregateRoute.servedCount(),
            "the temporal aggregate of the copy serves revision " + revision);
      }
    }
    assertEquals(Set.of(), silent, "test setup: every query has an answer in some revision");
  }

  /**
   * FMT-503: the names "Aa" and "BB" have the same hash, and the entry of the removed one leads to the
   * other.
   */
  @Test
  @Verifies("FMT-503")
  void aFieldBehindARemovedNameIsFoundInTheCopy() throws Exception {
    final Path names = Files.createDirectories(directory.resolve("names"));
    final Path imported = Files.createDirectories(directory.resolve("imported"));
    Databases.createJsonDatabase(new DatabaseConfiguration(names.resolve(DATABASE)));
    final var export = new ByteArrayOutputStream();
    try (var database = Databases.openJsonDatabase(names.resolve(DATABASE))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (var session = database.beginResourceSession(RESOURCE); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"Aa\":1,\"c\":7},{\"BB\":2,\"c\":7},{\"BB\":5,\"c\":8}]"),
            JsonNodeTrx.Commit.NO);
        writer.moveTo(3);
        writer.remove();
        writer.commit();
      }
      new HistoryExport(database).write(export);
    }
    new HistoryImport(new ByteArrayInputStream(export.toByteArray())).into(imported.resolve(DATABASE));
    Databases.clearGlobalCaches();

    try (var original = new Shell(names); var copied = new Shell(imported)) {
      for (final var answer : Map.of("sum(for $r in DOC[] return $r.BB)", "7",
          "count(for $r in DOC[] where $r.BB gt 3 return $r)", "1",
          "for $r in DOC[] let $c := $r.c group by $c order by $c return sum($r.BB)", "2 5").entrySet()) {
        final String text = text(answer.getKey(), 1);
        assertEquals(answer.getValue(), original.scan(text), text);
        assertEquals(answer.getValue(), copied.scan(text), text);
        assertEquals(answer.getValue(), copied.indexed(text), text + " with indexes");
      }
    }
  }

  /** Runs queries against one store, with and without its indexes. */
  private static final class Shell implements AutoCloseable {
    private final BasicJsonDBStore store;
    private final SirixQueryContext scanContext;
    private final SirixCompileChain scan;
    private final SirixQueryContext indexedContext;
    private final SirixCompileChain indexed;

    Shell(final Path location) {
      store = BasicJsonDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
      scanContext = SirixQueryContext.createWithJsonStore(store);
      scan = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
      indexedContext = SirixQueryContext.createWithJsonStore(store);
      indexed = SirixCompileChain.createWithJsonStore(store);
    }

    String scan(final String text) throws Exception {
      return run(scan, scanContext, text);
    }

    String indexed(final String text) throws Exception {
      return run(indexed, indexedContext, text);
    }

    @Override
    public void close() {
      indexed.close();
      indexedContext.close();
      scan.close();
      scanContext.close();
      store.close();
    }
  }

  private static String text(final String query, final int revision) {
    return query.replace("DOC", "jn:doc('DB','" + RESOURCE + "',REV)")
                .replace("DB", DATABASE)
                .replace("REV", Integer.toString(revision));
  }

  private static String aggregate(final int revision) {
    return "for $r in " + text("DOC", revision) + "[] where xs:dateTime($r.lo) le xs:dateTime('" + POINT
        + "') and xs:dateTime('" + POINT + "') lt xs:dateTime($r.hi) let $g := $r.g group by $g "
        + "let $c := count($r), $s := sum($r.n), $l := min($r.n), $h := max($r.n) "
        + "order by $g return {\"g\":$g,\"c\":$c,\"s\":$s,\"l\":$l,\"h\":$h}";
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String text)
      throws Exception {
    TemporalAggregateTestSupport.await(context);
    try (var output = new ByteArrayOutputStream();
        var writer = new PrintWriter(output, false, StandardCharsets.UTF_8)) {
      new Query(chain, text).serialize(context, writer);
      writer.flush();
      return output.toString(StandardCharsets.UTF_8).trim();
    }
  }
}
