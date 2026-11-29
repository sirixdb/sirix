/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.optimizer.stats;

import io.brackit.query.Query;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-702: the planner's size estimates read the stored descendant count only when
 * {@code hasDescendantCounts()} is true (JAPI-112), and otherwise use their existing fallbacks: the
 * node-key frontier for {@link DocumentNodeCount#estimate} and stride 1 for the histogram sampling
 * of {@link HistogramCollector}. Neither may call the refusing {@code getDescendantCount()} nor
 * traverse, and no query's result may depend on whether its resource has counts.
 *
 * <p>
 * Written from {@code spec/QRY-query-execution.md} (QRY-702) before the implementation exists
 * (CONV-103); planned until descendant-count step 2 lands ({@link CountSteps}). The same JSON
 * fixture is created with counts on and with counts off ({@code hashType} NONE in both, so the
 * resources differ only in {@code descendantCounts}). The sampling stride is observed from outside:
 * the fixture is an array of {@link #RECORDS} objects whose field {@code v} holds its position, so
 * a stride-1 sample of {@link #SAMPLE} values covers exactly the first {@code SAMPLE} positions,
 * and a larger stride reaches further into the array.
 */
final class DescendantCountPlannerConformanceTest {

  private static final String DATABASE = "planner-db";

  private static final String RESOURCE = "planner";

  /** Objects in the fixture array; each is one object plus one fused member, two counted records. */
  private static final int RECORDS = 4_300;

  /**
   * Sample size: the stored root count (8,601) divided by twice this is 21. The stride is odd so it
   * cannot step only over the object records and miss every fused {@code v} member.
   */
  private static final int SAMPLE = 200;

  @TempDir
  Path directory;

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "QRY-702")
  @DisplayName("QRY-702: DocumentNodeCount.estimate returns the root's stored count with counts on, the frontier without")
  void estimateUsesTheStoredCountOnlyWhenTheResourceHasCounts() {
    final Path on = create("on", true, fixture(RECORDS));
    final Path off = create("off", false, fixture(RECORDS));
    try (final BasicJsonDBStore store = store(on, true);
        final JsonResourceSession session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertTrue(CountSeam.hasDescendantCounts(session.getResourceConfig()));
      rtx.moveToDocumentRoot();
      final long stored = rtx.getDescendantCount();
      assertEquals(1 + 2L * RECORDS, stored, "TXN-901: the array plus two records per object");
      assertEquals(stored, DocumentNodeCount.estimate(rtx), "QRY-702: with counts the estimate is the stored count");
    }
    try (final BasicJsonDBStore store = store(off, false);
        final JsonResourceSession session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertTrue(!CountSeam.hasDescendantCounts(session.getResourceConfig()));
      rtx.moveToDocumentRoot();
      final long estimate = assertDoesNotThrow(() -> DocumentNodeCount.estimate(rtx),
          "QRY-702: the estimate MUST NOT call the refusing getDescendantCount()");
      assertEquals(rtx.getMaxNodeKey(), estimate, "QRY-702: without counts the estimate is the node-key frontier");
    }
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "QRY-702")
  @DisplayName("QRY-702: histogram sampling uses stride 1 without counts and stored count / (2 x sample) with them")
  void samplingStrideFollowsTheStoredCountOnlyWithCounts() {
    final Path on = create("on", true, fixture(RECORDS));
    final Path off = create("off", false, fixture(RECORDS));

    final Histogram withoutCounts = assertDoesNotThrow(() -> collect(off, false, SAMPLE),
        "QRY-702: sampling MUST NOT call the refusing getDescendantCount()");
    assertNotNull(withoutCounts);
    assertEquals(SAMPLE, withoutCounts.totalCount(), "a stride-1 sample fills its sample size from the start");
    assertEquals(0.0, withoutCounts.minValue());
    assertEquals(SAMPLE - 1.0, withoutCounts.maxValue(),
        "QRY-702: stride 1 without counts: the sample is exactly the first " + SAMPLE + " values");

    final Histogram withCounts = collect(on, true, SAMPLE);
    assertNotNull(withCounts);
    final long stride = Math.max(1L, (1 + 2L * RECORDS) / (2L * SAMPLE));
    assertEquals(21, stride, "the fixture is sized so the stored-count stride is odd and greater than one");
    assertTrue(withCounts.maxValue() >= SAMPLE,
        "QRY-702: with counts the stride is the stored count / (2 x sample size), so the sample reaches past the "
            + "first " + SAMPLE + " values; max was " + withCounts.maxValue());
    assertTrue(withCounts.totalCount() <= SAMPLE);
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "QRY-702")
  @DisplayName("QRY-702: the stored-count stride is at least 1")
  void storedCountStrideIsAtLeastOne() {
    final int records = 50;
    final Path on = create("small-on", true, fixture(records));
    final Path off = create("small-off", false, fixture(records));
    for (final Histogram histogram : List.of(collect(on, true, SAMPLE), collect(off, false, SAMPLE))) {
      assertNotNull(histogram);
      assertEquals(records, histogram.totalCount(),
          "QRY-702: a stored count below twice the sample size gives stride 1, so every value is sampled");
      assertEquals(records - 1.0, histogram.maxValue());
    }
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "QRY-702")
  @DisplayName("QRY-702: planner-sensitive queries return identical results with and without counts")
  void queryResultsDoNotDependOnCounts() {
    final Path on = create("on", true, fixture(RECORDS));
    final Path off = create("off", false, fixture(RECORDS));
    final String doc = "jn:doc('" + DATABASE + "','" + RESOURCE + "')";
    final List<String> queries = List.of("count(" + doc + "[])", "sum(for $r in " + doc + "[] return $r.v)",
        "for $r in " + doc + "[] where $r.v gt 3990 order by $r.v descending return $r.v",
        "count(for $r in " + doc + "[] where $r.v lt 100 return $r)",
        "for $r in " + doc + "[] let $k := $r.v mod 7 group by $k order by $k return {\"k\":$k,\"n\":count($r)}",
        "max(for $r in " + doc + "[] return $r.v)");
    for (final String query : queries) {
      final String expected = run(off, false, query);
      assertEquals(expected, run(on, true, query), "QRY-702: the result of " + query + " MUST NOT depend on counts");
    }
  }

  // ---------------------------------------------------------------------------------------------

  private static String fixture(final int records) {
    final StringBuilder json = new StringBuilder(records * 10).append('[');
    for (int i = 0; i < records; i++) {
      if (i != 0) {
        json.append(',');
      }
      json.append("{\"v\":").append(i).append('}');
    }
    return json.append(']').toString();
  }

  private Path create(final String name, final boolean counts, final String json) {
    final Path location = directory.resolve(name);
    try (final BasicJsonDBStore store = store(location, counts)) {
      store.create(DATABASE, RESOURCE, json);
    }
    return location;
  }

  private static BasicJsonDBStore store(final Path location, final boolean counts) {
    final BasicJsonDBStore.Builder builder =
        BasicJsonDBStore.newBuilder().location(location).hashType(HashType.NONE).buildPathSummary(true);
    CountSeam.invoke(builder, "descendantCounts", "QRY-702", CountSteps.COUNTS, new Class<?>[] {boolean.class}, counts);
    return builder.build();
  }

  private static Histogram collect(final Path location, final boolean counts, final int sample) {
    final StatisticsCatalog catalog = StatisticsCatalog.getInstance();
    try (final BasicJsonDBStore store = store(location, counts)) {
      return new HistogramCollector(store).collect(DATABASE, RESOURCE, "v", sample);
    } finally {
      catalog.invalidateDatabase(DATABASE);
    }
  }

  private static String run(final Path location, final boolean counts, final String query) {
    try (final BasicJsonDBStore store = store(location, counts);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (final PrintWriter writer = new PrintWriter(out, false, StandardCharsets.UTF_8)) {
        new Query(chain, query).serialize(context, writer);
      }
      return out.toString(StandardCharsets.UTF_8);
    }
  }
}
