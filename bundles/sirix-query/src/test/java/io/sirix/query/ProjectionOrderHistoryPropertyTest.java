/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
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
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.io.StorageType;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-310 as a query sees it: random inserts, deletes, moves and updates at random places, and in
 * every revision each query answered from the projection equals the answer of the generic pipeline.
 */
@Isolated
@Verifies("FMT-310")
final class ProjectionOrderHistoryPropertyTest {

  private static final String DATABASE = "order-history";
  private static final String RESOURCE = "records";
  private static final String[] DEPARTMENTS = {"Eng", "Sales", "HR"};

  /** Queries over the records {@code $doc[]} of one revision. The last ones depend on their order. */
  private static final String[] QUERIES = {"sum(for $r in $doc[] return $r.n)", "min(for $r in $doc[] return $r.n)",
      "max(for $r in $doc[] return $r.n)", "count(for $r in $doc[] where $r.n > 500 return $r)",
      "for $r in $doc[] let $d := $r.dept group by $d let $c := count($r), $s := sum($r.n) order by $d "
          + "return {\"dept\":$d,\"count\":$c,\"sum\":$s}",
      "for $r in $doc[] where xs:dateTime($r.lo) le xs:dateTime('2024-01-02T00:00:00Z') "
          + "and xs:dateTime('2024-01-02T00:00:00Z') lt xs:dateTime($r.hi) "
          + "let $g := $r.g group by $g let $count := count($r), $sum := sum($r.n) "
          + "order by $g return {\"g\":$g,\"count\":$count,\"sum\":$sum}",
      "for $r in $doc[] return $r.n", "for $r in $doc[] where $r.n > 900 return $r.dept"};

  @Property(tries = 6, shrinking = ShrinkingMode.OFF)
  void everyRevisionAnswersLikeTheDocument(@ForAll final long seed, @ForAll final VersioningType versioning)
      throws Exception {
    check(seed, versioning, 40);
  }

  @Example
  void hundredsOfCommitsAnswerLikeTheDocument() throws Exception {
    check(20_261_225L, VersioningType.SLIDING_SNAPSHOT, 300);
  }

  private static void check(final long seed, final VersioningType versioning, final int commits) throws Exception {
    final Path root = Files.createTempDirectory("sirix-order-queries-");
    final Path path = root.resolve(DATABASE);
    try {
      final Random random = new Random(seed);
      final List<Long> records = create(path, versioning, random);
      final int first;
      try (var store = BasicJsonDBStore.newBuilder().location(root).storageType(StorageType.FILE_CHANNEL).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          JsonResourceSession session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
          var served = SirixCompileChain.createWithJsonStore(store);
          var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        first = session.getMostRecentRevisionNumber();
        for (int commit = 0; commit < commits; commit++) {
          change(writer, records, random);
          writer.commit();
          final int revision = session.getMostRecentRevisionNumber();
          compare(context, served, generic, revision);
          compare(context, served, generic, first + random.nextInt(revision - first + 1));
        }
      }
      clearCaches();
      try (var store = BasicJsonDBStore.newBuilder().location(root).storageType(StorageType.FILE_CHANNEL).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          JsonResourceSession session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
          var served = SirixCompileChain.createWithJsonStore(store);
          var generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        for (int revision = first; revision <= session.getMostRecentRevisionNumber(); revision++) {
          compare(context, served, generic, revision);
        }
      }
    } finally {
      clearCaches();
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static void clearCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  private static void compare(final SirixQueryContext context, final SirixCompileChain served,
      final SirixCompileChain generic, final int revision) throws Exception {
    TemporalAggregateTestSupport.await(context);
    final long before = ProjectionIndexCatalog.servedCount();
    final long aggregatesBefore = TemporalAggregateRoute.servedCount();
    final List<String> answers = new ArrayList<>(QUERIES.length);
    for (final String query : QUERIES) {
      answers.add(run(served, context, revision, query));
    }
    assertTrue(ProjectionIndexCatalog.servedCount() > before, "revision " + revision + " has to use the projection");
    assertTrue(TemporalAggregateRoute.servedCount() > aggregatesBefore,
        "revision " + revision + " has to use the temporal aggregates");
    for (int index = 0; index < QUERIES.length; index++) {
      assertEquals(run(generic, context, revision, QUERIES[index]), answers.get(index),
          "revision " + revision + ": " + QUERIES[index]);
    }
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final int revision,
      final String query) throws Exception {
    try (ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintWriter writer = new PrintWriter(output, false, StandardCharsets.UTF_8)) {
      new Query(chain,
          "let $doc := jn:doc('" + DATABASE + "','" + RESOURCE + "'," + revision + ") return " + query).serialize(
              context, writer);
      writer.flush();
      return output.toString(StandardCharsets.UTF_8);
    }
  }

  /** @return the records' keys in document order */
  private static List<Long> create(final Path path, final VersioningType versioning, final Random random) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final List<Long> records = new ArrayList<>();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .validTimePaths("lo", "hi")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        for (int index = 0; index < 60; index++) {
          insert(writer, records, index, random);
        }
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, DATABASE);
        final List<io.brackit.query.util.path.Path<QNm>> fields = new ArrayList<>();
        for (final String field : List.of("g", "n", "dept", "lo", "hi")) {
          fields.add(io.brackit.query.util.path.Path.parse("/[]/" + field, PathParser.Type.JSON));
        }
        final IndexDef projection =
            IndexDefs.createProjectionIdxDef(io.brackit.query.util.path.Path.parse("/[]", PathParser.Type.JSON), fields,
                List.of(Type.LON, Type.LON, Type.STR, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(Set.of(projection), writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("g"), List.of("count(*)", "sum(n)"));
        writer.commit();
      }
    }
    return records;
  }

  private static void insert(final JsonNodeTrx writer, final List<Long> records, final int index, final Random random) {
    final String record = "{\"g\":" + random.nextInt(3) + ",\"n\":" + random.nextInt(1000) + ",\"dept\":\""
        + DEPARTMENTS[random.nextInt(DEPARTMENTS.length)] + "\",\"lo\":\"2024-01-0" + (1 + random.nextInt(4))
        + "T00:00:00Z\",\"hi\":\"2025-01-01T00:00:00Z\"}";
    if (index == 0) {
      toArray(writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
    } else {
      assertTrue(writer.moveTo(records.get(index - 1)));
      writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
    }
    records.add(index, writer.getNodeKey());
  }

  private static void toArray(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
  }

  /** A transaction's worth of changes: a run at one place, and single ones anywhere. */
  private static void change(final JsonNodeTrx writer, final List<Long> records, final Random random) {
    final int place = random.nextInt(3) == 0
        ? random.nextInt(records.size() + 1)
        : 0;
    final int run = random.nextInt(12);
    for (int index = 0; index < run; index++) {
      insert(writer, records, place + (random.nextBoolean()
          ? index
          : 0), random);
    }
    for (int index = 0; index < 8; index++) {
      final int at = random.nextInt(records.size());
      switch (random.nextInt(4)) {
        case 0, 1 -> {
          final long moved = records.remove(at);
          final int target = random.nextBoolean()
              ? 0
              : records.size() / 2;
          if (target == 0) {
            toArray(writer);
            writer.moveSubtreeToFirstChild(moved);
          } else {
            assertTrue(writer.moveTo(records.get(target - 1)));
            writer.moveSubtreeToRightSibling(moved);
          }
          records.add(target, moved);
        }
        case 2 -> {
          if (records.size() > 20) {
            assertTrue(writer.moveTo(records.remove(at)));
            writer.remove();
          }
        }
        default -> {
          assertTrue(writer.moveTo(records.get(at)));
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToRightSibling());
          writer.setNumberValue(random.nextInt(1000));
        }
      }
    }
  }
}
