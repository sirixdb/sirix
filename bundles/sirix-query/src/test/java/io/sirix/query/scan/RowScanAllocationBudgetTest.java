/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import com.sun.management.ThreadMXBean;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.Databases;
import io.sirix.access.trx.page.NodeStorageEngineReader.PageReferenceToPage;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.ValueClass;
import io.sirix.query.scan.SirixVectorizedExecutor.CompiledPredicate;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, <em>Work</em>: a scan of loaded row pages allocates 0 bytes for a page, a lane and a
 * value, and it looks at a text of a dictionary once in a page, however many shapes share the
 * dictionary.
 */
@Verifies("FMT-279")
@Isolated
final class RowScanAllocationBudgetTest {

  private static final int RECORDS = 1_500;
  /** Of a page: a record has more than five nodes. */
  private static final int MOST_ROWS = 200;
  /** How often each page is read in the smaller window. One operation reads one page. */
  private static final int ROUNDS = 40;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    RowScanStores.clearCaches();
  }

  @FunctionalInterface
  private interface Scan {
    long page(KeyValueLeafPage page);
  }

  @FunctionalInterface
  private interface Body {
    void run(SirixVectorizedExecutor executor, List<KeyValueLeafPage> pages) throws Exception;
  }

  private void withPages(final Body test) throws Exception {
    final Path location = directory.resolve("rows");
    RowScanStores.writeRows(location, RECORDS);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final StorageEngineReader reader = session.beginStorageEngineReader()) {
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 1, 1);
      final List<KeyValueLeafPage> pages = new ArrayList<>();
      for (long pageKey = 1;; pageKey++) {
        final PageReferenceToPage found = reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, pageKey, 0, 1));
        if (found == null || found.page() == null) {
          break;
        }
        assertNotNull(((KeyValueLeafPage) found.page()).rows(), "a page without rows");
        pages.add((KeyValueLeafPage) found.page());
      }
      assertTrue(pages.size() > 5, "too few pages: " + pages.size());
      test.run(executor, pages);
    }
  }

  private static void assertAllocatesNothing(final String what, final List<KeyValueLeafPage> pages, final Scan scan)
      throws Exception {
    final KeyValueLeafPage[] loaded = pages.toArray(new KeyValueLeafPage[0]);
    final int count = loaded.length;
    long once = 0;
    for (final KeyValueLeafPage page : loaded) {
      once += scan.page(page);
    }
    assertTrue(once != 0, what + " finds nothing");
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, what, ROUNDS * count, 3,
        (operations, plantedObjects) -> {
          long sum = 0;
          for (int i = 0; i < operations; i++) {
            sum += scan.page(loaded[i % count]);
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return sum;
        });
    assertEquals(once * ROUNDS, windows.results()[0], what);
  }

  @Test
  void aFilterAllocatesNothingForAPage() throws Exception {
    withPages((executor, pages) -> {
      final PredicateNode number = new PredicateNode.NumCmp("id", "lt", 1_200);
      final PredicateNode decimal = new PredicateNode.DecCmp("price", "lt", new BigDecimal("60.5"));
      final PredicateNode name = new PredicateNode.StrNe("name", "name 3");
      final PredicateNode own = new PredicateNode.StrContains("own", "7");
      final PredicateNode time = new PredicateNode.StrCmp("at", "ge", "2024-03-15");
      final PredicateNode all = new PredicateNode.And(List.of(number, new PredicateNode.BoolRef("on"),
          new PredicateNode.Or(List.of(decimal, new PredicateNode.Not(name))), own, time));
      for (final PredicateNode predicate : List.of(number, decimal, name, own, time, all)) {
        final CompiledPredicate compiled = executor.compile(predicate);
        final RowPredicate rows = RowPredicate.of(compiled, -1);
        assertNotNull(rows);
        assertAllocatesNothing("a filter of row pages by " + predicate, pages, page -> {
          assertTrue(rows.open(page));
          return rows.count() + rows.scan().slotCount();
        });
      }
    });
  }

  /**
   * A store without row pages pays nothing for the scans of rows: neither a filter nor a scan for a
   * field makes room for the values of a page before it sees one that has rows.
   */
  @Test
  void aStoreWithoutRowPagesPaysForNoRoom() throws Exception {
    final Path location = directory.resolve("slotted");
    RowScanStores.writeSlotted(location, RECORDS);
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final StorageEngineReader reader = session.beginStorageEngineReader()) {
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 1, 1);
      final CompiledPredicate compiled = executor.compile(new PredicateNode.And(
          List.of(new PredicateNode.NumCmp("id", "lt", 1_200), new PredicateNode.StrContains("own", "7"))));
      final KeyValueLeafPage page =
          (KeyValueLeafPage) reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 1, 0, 1)).page();
      long least = Long.MAX_VALUE;
      for (int run = 0; run < 20; run++) {
        final long before = threads.getCurrentThreadAllocatedBytes();
        final RowPredicate filter = RowPredicate.of(compiled, -1);
        final boolean rows = filter.open(page) | RowFieldScan.ofField(compiled.fieldNameKeys[0], -1).open(page);
        least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
        assertFalse(rows, "a page of rows");
      }
      assertTrue(least <= 600, least + " bytes for three objects without rows");
    }
  }

  /**
   * Each thread of a query has a filter of its own. In a store with few row pages most of them see one page or two, so a
   * filter of numbers makes no room for texts, for counts of a dictionary, for single records or for values that it
   * compares where they are.
   */
  @Test
  void aFilterMakesRoomOnlyForWhatItReads() throws Exception {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    withPages((executor, pages) -> {
      final CompiledPredicate compiled = executor.compile(new PredicateNode.NumCmp("id", "lt", 1_200));
      long least = Long.MAX_VALUE;
      for (int run = 0; run < 20; run++) {
        final long before = threads.getCurrentThreadAllocatedBytes();
        final RowPredicate filter = RowPredicate.of(compiled, -1);
        assertTrue(filter.open(pages.get(run % 2)));
        assertTrue(filter.count() > 0);
        least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      }
      // One array is needed, for the rows of a page with several shapes. The arrays of a filter that needs all of them take
      // 57,000 more than what is left.
      assertTrue(least <= MOST_ROWS * Long.BYTES + 9_500, least + " bytes for a filter of one number and its first page");
    });
  }

  /** An array of a long for each of the 1,024 slots of a page takes 8,208 bytes; no page here has more than a fifth of so many rows. */
  @Test
  void theNumbersOfAFieldTakeRoomForTheRowsOfThePageAndNotForItsSlots() throws Exception {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    withPages((executor, pages) -> {
      final int id = executor.compile(new PredicateNode.NumCmp("id", "lt", 0)).fieldNameKeys[0];
      long least = Long.MAX_VALUE;
      for (int run = 0; run < 20; run++) {
        long numbers = 0;
        final long before = threads.getCurrentThreadAllocatedBytes();
        final RowFieldScan scan = RowFieldScan.ofField(id, -1);
        assertTrue(scan.open(pages.get(run % 2)));
        for (int group = 0; group < scan.groups(); group++) {
          scan.lanes().lane(group, 0);
          numbers += scan.decode(group);
        }
        least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
        assertTrue(numbers > 0 && numbers <= MOST_ROWS, numbers + " numbers");
      }
      assertTrue(least < 8_208, least + " bytes for the numbers of a first page");
    });
  }

  @Test
  void valuesAndGroupsAllocateNothingForAPage() throws Exception {
    withPages((executor, pages) -> {
      final int id = executor.compile(new PredicateNode.NumCmp("id", "lt", 0)).fieldNameKeys[0];
      final RowFieldScan numbers = RowFieldScan.ofField(id, -1);
      assertAllocatesNothing("the sum of a number of row pages", pages, page -> {
        assertTrue(numbers.open(page));
        long sum = 0;
        for (int group = 0; group < numbers.groups(); group++) {
          numbers.lanes().lane(group, 0);
          assertTrue(numbers.aggregate(numbers.decode(group)));
          sum += numbers.sum + numbers.min + numbers.max;
        }
        return sum;
      });
      final int name = executor.compile(new PredicateNode.StrEq("name", "")).fieldNameKeys[0];
      final RowFieldScan texts = RowFieldScan.ofField(name, -1);
      assertAllocatesNothing("the groups of a text of row pages", pages, page -> {
        assertTrue(texts.open(page));
        long rows = 0;
        final RowLanes lanes = texts.lanes();
        for (int group = 0; group < texts.groups(); group++) {
          if (!texts.isCounted(group) && lanes.lane(group, 0) == ValueClass.TEXT && lanes.different() != 0) {
            final int different = texts.countTexts(group);
            for (int code = 0; code < different; code++) {
              rows += (lanes.textOfCode(code) >>> 32) * texts.counts[code];
            }
          }
        }
        return rows;
      });
    });
  }

  @Test
  void aTextOfADictionaryIsComparedOnceInAPage() throws Exception {
    withPages((executor, pages) -> {
      final RowPredicate rows = RowPredicate.of(executor.compile(new PredicateNode.StrNe("name", "name 3")), -1);
      assertNotNull(rows);
      int shapes = 0;
      for (final KeyValueLeafPage page : pages) {
        final long before = rows.testedTexts();
        assertTrue(rows.open(page));
        assertTrue(rows.count() > 0);
        shapes = Math.max(shapes, rows.scan().groups());
        final long tested = rows.testedTexts() - before;
        assertTrue(tested <= RowScanStores.NAMES, tested + " texts compared in a page of " + RowScanStores.NAMES);
      }
      assertTrue(shapes > 2, "the pages have one shape each, so that this says nothing");
      assertTrue(rows.testedTexts() > 0, "no page has a dictionary");
    });
  }
}
