/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.query.scan.VectorizedRouteRefusedException;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.projection.ProjectionIndexByteScan;
import io.sirix.query.scan.SirixVectorizedExecutor.ComputedLane;
import io.sirix.query.scan.SirixVectorizedExecutor.GroupMembership;
import io.sirix.query.scan.SirixVectorizedExecutor.GroupRouting;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * QRY-940: each entry point of the vectorized executor leaves an evaluation to the generic pipeline
 * if a name of it is repeated, whatever the name is for, and serves it if no name or only a foreign
 * one is repeated. One resource for each name, in which one object has this name twice.
 */
@Verifies("QRY-940")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class RepeatedNamesEntryPointsTest {

  private static final int RECORDS = 60;
  private static final String[] SOURCE = {"s", "[]"};
  /** The names that a resource may repeat: {@code z} belongs to no query, and "none" repeats none. */
  private static final List<String> NAMES = List.of("none", "z", "s", "a", "b", "c", "g", "t", "o", "p");
  private static final String NO_SUMMARY = "no path summary";

  private static final PredicateNode B_ABOVE_5 = new PredicateNode.NumCmp("b", "gt", 5L);
  private static final int[] SUM_OF_TWO = {0, 1, ProjectionIndexByteScan.COMPUTED_OP_ADD};

  @FunctionalInterface
  private interface Call {
    @Nullable
    Object on(SirixVectorizedExecutor executor) throws Exception;
  }

  /** An entry point with the names it uses. */
  enum EntryPoint {
    GROUP_BY_COUNT("sg", e -> e.executeGroupByCount(null, SOURCE, "g")), PREDICATE_COUNT("sb",
        e -> e.executePredicateCount(null, SOURCE, B_ABOVE_5)), PREDICATE_GROUP_BY_COUNT("sbg",
            e -> e.executePredicateGroupByCount(null, SOURCE, B_ABOVE_5, "g")), GROUP_BY_COUNT_MULTI("sbgc",
                e -> e.executeGroupByCountMulti(null, SOURCE, new String[] {"g", "c"}, new String[] {"k", "l"}, "n",
                    B_ABOVE_5)), PREDICATE_AGGREGATE("sab",
                        e -> e.executePredicateAggregate(null, SOURCE, B_ABOVE_5, "sum", "a")), COUNT_DISTINCT("sg",
                            e -> e.executeCountDistinct(null, SOURCE, "g")), AGGREGATE("sa",
                                e -> e.executeAggregate(null, SOURCE, "sum", "a")), AGGREGATE_OF_A_CHAIN("sop",
                                    e -> e.executeAggregate(null, SOURCE, "sum", "o/p")), BINARY_AGGREGATE("sac",
                                        e -> e.executeBinaryAggregate(null, SOURCE, "sum", "a", "*",
                                            "c")), MASKED_COLUMNS(
                                                "sac",
                                                e -> e.maskedColumns(SOURCE, null, new String[] {"a",
                                                    "c"})), GROUP_BY_AGGREGATE("sabg", e -> group(e, B_ABOVE_5, "a",
                                                        null, null)), GROUP_BY_CONDITIONAL_KEY(
                                                            "sabct",
                                                            e -> group(e, null, "a", new String[] {"b", "c"},
                                                                null)), GROUP_WITH_MEMBERSHIP(
                                                                    "sabg",
                                                                    e -> group(e, null, "a", null, new GroupRouting(
                                                                        LongStream.range(0, 4_000).toArray(), null,
                                                                        new GroupMembership("b",
                                                                            new LongOpenHashSet(new long[] {1, 2, 3}),
                                                                            false)))), GROUP_WITH_A_COMPUTED_LANE(
                                                                                "sgac",
                                                                                e -> group(e, null,
                                                                                    SirixVectorizedExecutor.COMPUTED_LANE_PREFIX
                                                                                        + "0",
                                                                                    null,
                                                                                    new GroupRouting(null,
                                                                                        new ComputedLane[] {
                                                                                            new ComputedLane(
                                                                                                new String[] {"a", "c"},
                                                                                                SUM_OF_TWO,
                                                                                                new long[0])}))), CONST_GROUP_AGGREGATE(
                                                                                                    "sab",
                                                                                                    e -> e.executeConstGroupAggregate(
                                                                                                        null, SOURCE,
                                                                                                        B_ABOVE_5,
                                                                                                        new String[] {
                                                                                                            "sum"},
                                                                                                        new String[] {
                                                                                                            "a"},
                                                                                                        new long[] {1},
                                                                                                        new String[] {
                                                                                                            "n"})), PREDICATE_SCAN(
                                                                                                                "sb",
                                                                                                                e -> e.predicateScanRecordKeys(
                                                                                                                    SOURCE,
                                                                                                                    B_ABOVE_5,
                                                                                                                    -1)), PREDICATE_SCAN_OF_A_FIELD(
                                                                                                                        "sab",
                                                                                                                        e -> e.predicateScanFieldValues(
                                                                                                                            SOURCE,
                                                                                                                            B_ABOVE_5,
                                                                                                                            "a",
                                                                                                                            -1)), SORTED_SCAN(
                                                                                                                                "sab",
                                                                                                                                e -> e.sortedScanRecordKeys(
                                                                                                                                    SOURCE,
                                                                                                                                    B_ABOVE_5,
                                                                                                                                    new String[] {
                                                                                                                                        "a"},
                                                                                                                                    new boolean[] {
                                                                                                                                        false},
                                                                                                                                    -1)), ROWS(
                                                                                                                                        "sab",
                                                                                                                                        e -> e.executeRowMaterialize(
                                                                                                                                            SOURCE,
                                                                                                                                            B_ABOVE_5,
                                                                                                                                            new String[] {
                                                                                                                                                "a"},
                                                                                                                                            new String[] {
                                                                                                                                                "x"},
                                                                                                                                            new int[] {
                                                                                                                                                0},
                                                                                                                                            new int[][] {
                                                                                                                                                null},
                                                                                                                                            new long[][] {
                                                                                                                                                null})), COMPUTED_AGGREGATE(
                                                                                                                                                    "sabc",
                                                                                                                                                    e -> e.executeComputedAggregate(
                                                                                                                                                        SOURCE,
                                                                                                                                                        B_ABOVE_5,
                                                                                                                                                        "sum",
                                                                                                                                                        new String[] {
                                                                                                                                                            "a",
                                                                                                                                                            "c"},
                                                                                                                                                        SUM_OF_TWO,
                                                                                                                                                        new long[0]));

    private final Set<String> names;
    private final Call call;

    EntryPoint(final String names, final Call call) {
      this.names = new TreeSet<>(List.of(names.split("")));
      this.call = call;
    }

    private static @Nullable Object group(final SirixVectorizedExecutor executor, final @Nullable PredicateNode where,
        final String summed, final String @Nullable [] condition, final @Nullable GroupRouting routing) {
      return executor.executeGroupByAggregate(null, SOURCE, where, new String[] {condition == null
          ? "g"
          : "t"}, new String[] {"k"}, new String[] {"sum"}, new String[] {summed}, new String[] {"n"}, null, null, null,
          -1, null, null, condition, condition == null
              ? null
              : new long[] {1, 1},
          condition == null
              ? null
              : new String[] {""},
          null, null, null, null, null, routing);
    }
  }

  private Database<JsonResourceSession> database;

  @BeforeAll
  void open(@TempDir final Path directory) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    for (final String name : NAMES) {
      store(name, name, true);
    }
    store(NO_SUMMARY, "a", false);
  }

  @AfterAll
  void close() {
    database.close();
  }

  private static String record(final int i, final String repeated) {
    final StringBuilder json = new StringBuilder("{");
    final List<String> members = new ArrayList<>(List.of("\"a\":" + i, "\"b\":" + i % 10, "\"c\":" + i % 7,
        "\"g\":" + i % 3, "\"t\":\"" + i % 3 + "\"", "\"z\":" + i, "\"o\":{\"p\":" + i + (repeated.equals("p")
            ? ",\"p\":1"
            : "") + "}"));
    for (final String member : List.copyOf(members)) {
      if (member.startsWith("\"" + repeated + "\"")) {
        members.add(member);
      }
    }
    return json.append(String.join(",", members)).append('}').toString();
  }

  private void store(final String resource, final String repeated, final boolean isSummarised) {
    final String records = String.join(",", IntStream.range(0, RECORDS)
                                                     .mapToObj(i -> record(i, i == 20
                                                         ? repeated
                                                         : "none"))
                                                     .toList());
    final String json = "{\"s\":[" + records + "]" + (repeated.equals("s")
        ? ",\"s\":[{\"a\":1}]"
        : "") + "}";
    database.createResource(ResourceConfiguration.newBuilder(resource).buildPathSummary(isSummarised).build());
    try (var session = database.beginResourceSession(resource); var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      if (isSummarised) {
        writer.commit();
        project(session, writer, "/s/[]", List.of("a", "b", "c", "g", "z", "t"));
      }
      writer.commit();
    }
  }

  private static void project(final JsonResourceSession session, final JsonNodeTrx writer, final String records,
      final List<String> columns) {
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(parse(records, PathParser.Type.JSON),
               columns.stream().map(name -> parse(records + "/" + name, PathParser.Type.JSON)).toList(),
               columns.stream()
                      .map(name -> name.equals("t")
                          ? Type.STR
                          : Type.LON)
                      .toList(),
               0, IndexDef.DbType.JSON)), writer);
  }

  private static boolean isServed(final Call call, final SirixVectorizedExecutor executor) throws Exception {
    try {
      return call.on(executor) != null;
    } catch (final VectorizedRouteRefusedException e) {
      return false;
    } finally {
      executor.close();
    }
  }

  private List<String> servedResources(final EntryPoint entryPoint, final List<String> resources) throws Exception {
    final List<String> served = new ArrayList<>();
    for (final String resource : resources) {
      try (var session = database.beginResourceSession(resource)) {
        if (isServed(entryPoint.call, new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1))) {
          served.add(resource);
        }
      }
    }
    return served;
  }

  @ParameterizedTest
  @EnumSource(EntryPoint.class)
  @DisplayName("an entry point declines when a name that it uses is repeated, and only then")
  void anEntryPointDeclinesForItsNamesOnly(final EntryPoint entryPoint) throws Exception {
    assertEquals(NAMES.stream().filter(name -> !entryPoint.names.contains(name)).toList(),
        servedResources(entryPoint, NAMES));
  }

  @Test
  @DisplayName("the executor of a write transaction knows the repetitions that are not committed")
  void aWriteTransactionKnowsItsRepetitions() throws Exception {
    database.createResource(ResourceConfiguration.newBuilder("array").build());
    final Call sum = executor -> executor.executeAggregate(null, new String[] {"[]"}, "sum", "a");
    try (var session = database.beginResourceSession("array"); var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2}]"), JsonNodeTrx.Commit.NO);
      writer.commit();
      project(session, writer, "/[]", List.of("a"));
      writer.commit();
      assertTrue(isServed(sum, new SirixVectorizedExecutor(writer, 1)), "nothing is repeated yet");
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":1,\"a\":2}"), JsonNodeTrx.Commit.NO);
      assertFalse(isServed(sum, new SirixVectorizedExecutor(writer, 1)));
      writer.rollback();
    }
  }

  @Test
  @DisplayName("a resource without a path summary is served as before, because nothing knows its names")
  void aResourceWithoutAPathSummaryIsServed() throws Exception {
    assertEquals(List.of(NO_SUMMARY), servedResources(EntryPoint.AGGREGATE, List.of(NO_SUMMARY)));
  }
}
