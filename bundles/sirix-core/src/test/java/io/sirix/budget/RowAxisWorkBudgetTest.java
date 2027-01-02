/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.page.ForcedForms;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, <em>Work</em>: a step of a cursor over row pages needs the pages that it needs with slots, seldom a search for
 * a row, and little from the page. Counted for each axis over a complete store, read-only and in a write transaction
 * that has changed nothing.
 *
 * <p>
 * Navigation must not be slower than with slots. That is a matter of instructions, which {@link RowAxisCounts} counts
 * and {@code docs/ROW_FORM_BUILD.md} records; this test keeps the work from growing.
 */
@Verifies("FMT-272")
@Isolated
final class RowAxisWorkBudgetTest {

  private static final int RECORDS = 700;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  private Map<String, WorkCapture.Captured<Long>> walk(final String form, final boolean writing) throws Exception {
    final Path store = directory.resolve(form);
    final Map<String, WorkCapture.Captured<Long>> done = new LinkedHashMap<>();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeReadOnlyTrx cursor = writing
            ? session.beginNodeTrx()
            : session.beginNodeReadOnlyTrx()) {
      final long end = cursor.getMaxNodeKey() + 1;
      for (final Map.Entry<String, RowAxisCounts.Walk> walk : RowAxisCounts.walks(cursor, 0, end).entrySet()) {
        done.put(walk.getKey(), WorkCapture.of(EngineWorkCounters.ROW_READS)
                                           .call(() -> RowAxisCounts.run(walk.getValue(), cursor, 0, end)));
      }
    }
    return done;
  }

  /**
   * The most that a step may cost, in thousandths: searches for a row, longs from shapes, loads from the page. The
   * records of the fixture have 14 nodes. What the numbers come from:
   *
   * <ul>
   * <li>A step inside a row and one to the next row of the same shape read one long, the head of the record, and
   * nothing from the page. A link inside the row is one long more, and an axis asks for one to four of them.
   * <li>A row is searched when an axis jumps: over a page, back to the array around the records, over a row that a
   * newer fragment has changed. One search is four loads.
   * <li>The links of a root are in lanes in the page.
   * <li>The ancestor axis starts anew at each node and ends at the document root, on another page.
   * <li>A write transaction takes a copy of each record, with all of its links, its revisions and its value.
   * </ul>
   */
  private static final Map<String, int[][]> BOUNDS = Map.of( //
      "child", new int[][] {{32, 2_800, 400}, {32, 9_800, 4_800}}, //
      "descendant", new int[][] {{18, 3_100, 340}, {18, 5_700, 3_200}}, //
      "following", new int[][] {{100, 5_200, 680}, {100, 17_000, 9_800}}, //
      "preceding", new int[][] {{175, 4_700, 970}, {175, 13_800, 7_800}}, //
      "following-sibling", new int[][] {{42, 2_900, 510}, {42, 8_900, 5_300}}, //
      "preceding-sibling", new int[][] {{45, 4_000, 530}, {45, 14_700, 6_600}}, //
      "ancestor", new int[][] {{940, 3_000, 6_900}, {940, 10_900, 21_900}}, //
      "post-order", new int[][] {{100, 6_200, 690}, {100, 17_100, 9_800}}, //
      "level-order", new int[][] {{42, 3_100, 430}, {42, 5_700, 3_500}});

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aStepOfAnAxisReadsNoMoreThanItNeeds(final boolean writing) throws Exception {
    try (final ForcedForms _ = ForcedForms.slotted()) {
      RowReadCounts.write(directory.resolve("slotted"), VersioningType.SLIDING_SNAPSHOT, RECORDS);
    }
    try (final ForcedForms _ = ForcedForms.rows()) {
      RowReadCounts.write(directory.resolve("rows"), VersioningType.SLIDING_SNAPSHOT, RECORDS);
    }
    final Map<String, WorkCapture.Captured<Long>> slotted = walk("slotted", writing);
    final Map<String, WorkCapture.Captured<Long>> rows = walk("rows", writing);
    assertEquals(BOUNDS.keySet(), rows.keySet());
    rows.forEach((axis, captured) -> {
      final long steps = captured.result();
      final WorkReport work = captured.work();
      final int[] bounds = BOUNDS.get(axis)[writing
          ? 1
          : 0];
      assertEquals(slotted.get(axis).result(), steps, axis);
      slotted.get(axis).work().assertZero(EngineWorkCounters.ROW_LOOKUPS, axis + ": the control has rows");
      if (!writing) {
        assertTrue(work.of(EngineWorkCounters.ROW_PAGE_LOOKUPS) > 0, axis + ": the control moves to another page");
      }
      work.assertExactly(EngineWorkCounters.ROW_PAGE_LOOKUPS,
          slotted.get(axis).work().of(EngineWorkCounters.ROW_PAGE_LOOKUPS), axis + ": other pages than with slots")
          .assertBetween(EngineWorkCounters.ROW_LOOKUPS, 1, steps * bounds[0] / 1_000,
              axis + ": a search for a row that the cursor is on or comes to next")
          .assertBetween(EngineWorkCounters.ROW_SHAPE_LONGS, steps, steps * bounds[1] / 1_000,
              axis + ": a look at a link that nobody asked for")
          .assertBetween(EngineWorkCounters.ROW_PAGE_LONGS, 1, steps * bounds[2] / 1_000,
              axis + ": a load from the page for a step that needs none");
    });
  }
}
