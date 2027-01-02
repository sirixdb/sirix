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
import io.sirix.page.ForcedForms;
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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.AfterParameterizedClassInvocation;
import org.junit.jupiter.params.BeforeParameterizedClassInvocation;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * QRY-940: each entry point of the vectorized executor leaves an evaluation to the generic pipeline
 * if a name of it is repeated, whatever the name is for, and serves it if no name or only a foreign
 * one is repeated. One resource for each name, in which one object has this name twice.
 */
@Verifies("QRY-940")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ParameterizedClass(name = "stored as rows: {0}")
@ValueSource(booleans = {false, true})
final class RepeatedNamesEntryPointsTest {

  @Parameter
  boolean asRows;

  private static final int RECORDS = 60;
  private static final String[] SOURCE = {"s", "[]"};
  /** The names that a resource may repeat: {@code z} belongs to no query, and "none" repeats none. */
  private static final List<String> NAMES = List.of("none", "z", "s", "a", "b", "c", "g", "t", "o", "p");
  private static final String NO_SUMMARY = "no path summary";

  private static final PredicateNode B_ABOVE_5 = new PredicateNode.NumCmp("b", "gt", 5L);
  private static final String COMPUTED = SirixVectorizedExecutor.COMPUTED_LANE_PREFIX + "0";
  private static final int[] SUM_OF_TWO = {0, 1, ProjectionIndexByteScan.COMPUTED_OP_ADD};

  @FunctionalInterface
  private interface Call {
    @Nullable
    Object on(SirixVectorizedExecutor executor) throws Exception;
  }

  /**
   * An entry point with the names it uses. Those with a chain use {@code o/p} where another one uses
   * a member of the record: a projection refuses a cell with two values, but not one below a later
   * member.
   */
  enum EntryPoint {
    GROUP_BY_COUNT("sg"), PREDICATE_COUNT("sb"), PREDICATE_GROUP_BY_COUNT("sbg"), GROUP_BY_COUNT_MULTI(
        "sbgc"), PREDICATE_AGGREGATE("sab"), COUNT_DISTINCT("sg"), AGGREGATE("sa"), AGGREGATE_OF_A_CHAIN(
            "sop"), BINARY_AGGREGATE("sac"), MASKED_COLUMNS(
                "sac"), GROUP_BY_AGGREGATE("sabg"), GROUP_BY_AGGREGATE_OF_A_CHAIN("sgop"), GROUP_BY_CONDITIONAL_KEY(
                    "sabct"), GROUP_BY_CONDITIONAL_KEY_OF_A_CHAIN("sabtop"), GROUP_WITH_MEMBERSHIP(
                        "sabg"), GROUP_WITH_MEMBERSHIP_OF_A_CHAIN(
                            "sagop"), GROUP_WITH_A_COMPUTED_LANE("sgac"), GROUP_WITH_A_COMPUTED_LANE_OF_A_CHAIN(
                                "sgaop"), CONST_GROUP_AGGREGATE("sab"), PREDICATE_SCAN("sb"), PREDICATE_SCAN_OF_A_FIELD(
                                    "sab"), SORTED_SCAN("sab"), ROWS("sab"), COMPUTED_AGGREGATE("sabc");

    private final Set<String> names;

    EntryPoint(final String names) {
      this.names = new TreeSet<>(List.of(names.split("")));
    }

    private @Nullable Object on(final SirixVectorizedExecutor executor) throws Exception {
      return switch (this) {
        case GROUP_BY_COUNT -> executor.executeGroupByCount(null, SOURCE, "g");
        case PREDICATE_COUNT -> executor.executePredicateCount(null, SOURCE, B_ABOVE_5);
        case PREDICATE_GROUP_BY_COUNT -> executor.executePredicateGroupByCount(null, SOURCE, B_ABOVE_5, "g");
        case GROUP_BY_COUNT_MULTI ->
          executor.executeGroupByCountMulti(null, SOURCE, names("g", "c"), names("k", "l"), "n", B_ABOVE_5);
        case PREDICATE_AGGREGATE -> executor.executePredicateAggregate(null, SOURCE, B_ABOVE_5, "sum", "a");
        case COUNT_DISTINCT -> executor.executeCountDistinct(null, SOURCE, "g");
        case AGGREGATE -> executor.executeAggregate(null, SOURCE, "sum", "a");
        case AGGREGATE_OF_A_CHAIN -> executor.executeAggregate(null, SOURCE, "sum", "o/p");
        case BINARY_AGGREGATE -> executor.executeBinaryAggregate(null, SOURCE, "sum", "a", "*", "c");
        case MASKED_COLUMNS -> executor.maskedColumns(SOURCE, null, names("a", "c"));
        case GROUP_BY_AGGREGATE -> group(executor, B_ABOVE_5, "a", null, null);
        case GROUP_BY_AGGREGATE_OF_A_CHAIN -> group(executor, null, "o/p", null, null);
        case GROUP_BY_CONDITIONAL_KEY -> group(executor, null, "a", names("b", "c"), null);
        case GROUP_BY_CONDITIONAL_KEY_OF_A_CHAIN -> group(executor, null, "a", names("b", "o/p"), null);
        case GROUP_WITH_MEMBERSHIP -> group(executor, null, "a", null, membership("b"));
        case GROUP_WITH_MEMBERSHIP_OF_A_CHAIN -> group(executor, null, "a", null, membership("o/p"));
        case GROUP_WITH_A_COMPUTED_LANE -> group(executor, null, COMPUTED, null, sumOf("a", "c"));
        case GROUP_WITH_A_COMPUTED_LANE_OF_A_CHAIN -> group(executor, null, COMPUTED, null, sumOf("a", "o/p"));
        case CONST_GROUP_AGGREGATE -> executor.executeConstGroupAggregate(null, SOURCE, B_ABOVE_5, names("sum"),
            names("a"), new long[] {1}, names("n"));
        case PREDICATE_SCAN -> executor.predicateScanRecordKeys(SOURCE, B_ABOVE_5, -1);
        case PREDICATE_SCAN_OF_A_FIELD -> executor.predicateScanFieldValues(SOURCE, B_ABOVE_5, "a", -1);
        case SORTED_SCAN -> executor.sortedScanRecordKeys(SOURCE, B_ABOVE_5, names("a"), new boolean[] {false}, -1);
        case ROWS -> executor.executeRowMaterialize(SOURCE, B_ABOVE_5, names("a"), names("x"), new int[] {0},
            new int[][] {null}, new long[][] {null});
        case COMPUTED_AGGREGATE ->
          executor.executeComputedAggregate(SOURCE, B_ABOVE_5, "sum", names("a", "c"), SUM_OF_TWO, new long[0]);
      };
    }

    private static String[] names(final String... names) {
      return names;
    }

    private static GroupRouting membership(final String field) {
      return new GroupRouting(LongStream.range(0, 4_000).toArray(), null,
          new GroupMembership(field, new LongOpenHashSet(new long[] {1, 2, 3}), false));
    }

    private static GroupRouting sumOf(final String... fields) {
      return new GroupRouting(null, new ComputedLane[] {new ComputedLane(fields, SUM_OF_TWO, new long[0])});
    }

    private static @Nullable Object group(final SirixVectorizedExecutor executor, final @Nullable PredicateNode where,
        final String summed, final String @Nullable [] condition, final @Nullable GroupRouting routing) {
      final boolean isConditional = condition != null;
      return executor.executeGroupByAggregate(null, SOURCE, where, names(isConditional
          ? "t"
          : "g"), names("k"), names("sum"), names(summed), names("n"), null, null, null, -1, null, null, condition,
          isConditional
              ? new long[] {1, 1}
              : null,
          isConditional
              ? names("")
              : null,
          null, null, null, null, null, routing);
    }
  }

  private Database<JsonResourceSession> database;

  @BeforeParameterizedClassInvocation(injectArguments = false)
  void open(@TempDir final Path directory) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    try (final ForcedForms _ = asRows
        ? ForcedForms.rows()
        : ForcedForms.slotted()) {
      for (final String name : NAMES) {
        store(name, name, true);
      }
      store(NO_SUMMARY, "a", false);
    }
  }

  @AfterParameterizedClassInvocation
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
        if (repeated.equals("o")) {
          members.set(members.indexOf(member), "\"o\":{\"q\":1}");
        }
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
        project(session, writer, "/s/[]", List.of("a", "b", "c", "g", "z", "t", "o/p"));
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
        if (isServed(entryPoint::on, new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1))) {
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
    final Call sum = executor -> executor.executeAggregate(null, new String[] {"[]"}, "sum", "o/p");
    try (var session = database.beginResourceSession("array"); var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("[{\"a\":1,\"o\":{\"p\":1}},{\"a\":2,\"o\":{\"p\":2}}]"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      project(session, writer, "/[]", List.of("a", "o/p"));
      writer.commit();
      assertTrue(isServed(sum, new SirixVectorizedExecutor(writer, 1)), "nothing is repeated yet");
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"o\":{\"q\":1},\"o\":{\"p\":2}}"),
          JsonNodeTrx.Commit.NO);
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
