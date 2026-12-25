/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import static io.sirix.query.budget.QueryWorkCounters.FILTERED_AGGREGATE_PAGES;
import static io.sirix.query.budget.QueryWorkCounters.FILTERED_AGGREGATE_PAGES_DECLINED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.Databases;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import io.sirix.budget.WorkCapture.Captured;
import io.sirix.budget.WorkReport;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.query.scan.FilteredNumberAggregates;
import io.sirix.query.scan.QryFixture;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * QRY-905's work budget: a filtered sum over 20,000 records on FILE_CHANNEL, cold.
 *
 * <p>
 * A page of integers costs one column read and no record page. A resource whose pages all fall back
 * costs at most four column reads, plus one per worker, on top of the record route's reads, and a
 * resource whose pages fall back late costs an eighth of the pages served before. The record route,
 * measured the same way, is the control that shows both figures see the work.
 */
@Isolated
@Verifies("QRY-905")
final class FilteredNumberAggregateWorkBudgetTest {

  private static final int RECORDS = 20_000;
  private static final int SLOTS_PER_PAGE = 1_024;
  /** Declines the workers of a query take together before the next one stops its worker. */
  private static final int FREE_DECLINES = 4;
  /**
   * Four nodes a record, and so one page in twelve holds a decimal: fewer than the answered ones pay
   * for.
   */
  private static final int RECORDS_BETWEEN_DECIMALS = 12 * SLOTS_PER_PAGE / 4;
  /** {@code jn:doc} moves to the document's root array, on the first record page, before any scan. */
  private static final int PAGES_THE_SOURCE_OPENS = 1;

  @TempDir
  static Path dir;

  private static QryFixture fixture;

  /** One cold query: its result, its counted work and the document's record pages it left cached. */
  private record Measured(Outcome outcome, WorkReport work, long recordPages) {

    long storageReads() {
      return work.of(EngineWorkCounters.SCRATCH_READ_BORROWS);
    }
  }

  @BeforeAll
  static void storeFixtures() throws Exception {
    fixture = new QryFixture(dir, "budget-db", VersioningType.FULL, StorageType.FILE_CHANNEL, true);
    store("integers", i -> Integer.toString(i * 31 % 1_000));
    store("decimals", i -> i * 31 % 1_000 + ".25");
    store("late-decimals", i -> i < RECORDS / 2
        ? Integer.toString(i * 31 % 1_000)
        : i * 31 % 1_000 + ".25");
    store("rare-decimals", i -> i % RECORDS_BETWEEN_DECIMALS == 0
        ? i * 31 % 1_000 + ".25"
        : Integer.toString(i * 31 % 1_000));
  }

  @AfterAll
  static void dropDatabase() {
    fixture.drop();
  }

  private static void store(final String resource, final IntFunction<String> value) throws Exception {
    final List<String> records = new ArrayList<>(RECORDS);
    for (int i = 0; i < RECORDS; i++) {
      records.add("{\"id\":" + i + ",\"name\":\"n" + i % 100 + "\",\"x\":" + value.apply(i) + "}");
    }
    fixture.store(resource, "[" + String.join(",", records) + "]");
  }

  private static long pages(final String resource) {
    return fixture.maxNodeKey(resource) / SLOTS_PER_PAGE + 1;
  }

  private static Measured cold(final String resource, final int threads, final boolean columns) throws Exception {
    final String query = FilteredNumberAggregates.query("sum", fixture.src(resource), "$r.x ge 100 and $r.x lt 700");
    final Outcome expected = fixture.interpreter(query);
    Databases.clearGlobalCaches();
    final Captured<Outcome> captured =
        WorkCapture.of(FILTERED_AGGREGATE_PAGES, FILTERED_AGGREGATE_PAGES_DECLINED,
            EngineWorkCounters.SCRATCH_READ_BORROWS)
                   .call(() -> fixture.routeWithColumns(resource, -1, query, threads, columns));
    assertEquals(expected, captured.result(), query);
    long recordPages = 0L;
    for (final KeyValueLeafPage page : Databases.getGlobalBufferManager().getRecordPageCache().asMap().values()) {
      if (page.getIndexType() == IndexType.DOCUMENT) {
        recordPages++;
      }
    }
    return new Measured(captured.result(), captured.work(), recordPages);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void aPageOfIntegersCostsItsColumnsAndNoRecordPage(final int threads) throws Exception {
    final long pages = pages("integers");
    final Measured columns = cold("integers", threads, true);
    columns.work()
           .assertExactly(FILTERED_AGGREGATE_PAGES, pages, "a page of integers must be answered from its column")
           .assertZero(FILTERED_AGGREGATE_PAGES_DECLINED, "a page of integers must not fall back");
    final Measured records = cold("integers", threads, false);
    records.work().assertZero(FILTERED_AGGREGATE_PAGES, "the switch must leave every page to its records");
    assertTrue(records.recordPages() >= pages, "control: the record route reads every record page: " + records);
    assertTrue(columns.recordPages() <= PAGES_THE_SOURCE_OPENS,
        "the column route read record pages: " + columns + ", record route: " + records);
    assertTrue(columns.storageReads() <= records.storageReads(),
        "the column route read more from storage: " + columns + ", record route: " + records);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void aResourceOfDecimalsStopsTheAttempts(final int threads) throws Exception {
    final Measured columns = cold("decimals", threads, true);
    columns.work()
           .assertZero(FILTERED_AGGREGATE_PAGES, "a page of decimals has no complete number column")
           .assertExactly(FILTERED_AGGREGATE_PAGES_DECLINED, FREE_DECLINES + threads,
               "four fallbacks are free for the query, and the next one stops its worker");
    final Measured records = cold("decimals", threads, false);
    assertEquals(records.recordPages(), columns.recordPages(), "each page is read once as records");
    assertTrue(columns.storageReads() <= records.storageReads() + FREE_DECLINES + threads,
        "a fallback may cost one column read: " + columns + ", record route: " + records);
  }

  @Test
  void servedPagesPayForLaterFallbacks() throws Exception {
    final Measured columns = cold("late-decimals", 1, true);
    final long served = columns.work().of(FILTERED_AGGREGATE_PAGES);
    assertTrue(served >= 24, "fixture: enough pages must be served first: " + columns);
    columns.work()
           .assertExactly(FILTERED_AGGREGATE_PAGES_DECLINED, FREE_DECLINES + 1 + served / 8,
               "four fallbacks are free and every eighth served page pays for one more");
    final Measured records = cold("late-decimals", 1, false);
    assertTrue(columns.storageReads() <= records.storageReads() + FREE_DECLINES + 1 + served / 8,
        "a fallback may cost one column read: " + columns + ", record route: " + records);
  }

  /**
   * Whatever the workers' progress, no worker may stop while the answered pages pay for the others.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void rareFallbacksStopNoWorker(final int threads) throws Exception {
    final long rare = Math.ceilDiv(RECORDS, RECORDS_BETWEEN_DECIMALS);
    cold("rare-decimals", threads, true).work()
                                        .assertExactly(FILTERED_AGGREGATE_PAGES_DECLINED, rare,
                                            "a page falls back for its decimal")
                                        .assertExactly(FILTERED_AGGREGATE_PAGES, pages("rare-decimals") - rare,
                                            "every other page must be answered from its column");
  }

  /** Workers that answer no page share the allowance with those that answer all of theirs. */
  @Test
  void workersShareTheAllowance() throws Exception {
    final int threads = 4;
    final Measured columns = cold("late-decimals", threads, true);
    final long served = columns.work().of(FILTERED_AGGREGATE_PAGES);
    final long declined = columns.work().of(FILTERED_AGGREGATE_PAGES_DECLINED);
    assertTrue(served >= 24, "fixture: enough pages must be served: " + columns);
    assertTrue(declined <= FREE_DECLINES + threads + pages("late-decimals") / 8, columns.toString());
  }

  @Test
  void aSecondFilterOnTheSameExecutorReadsNothingFromStorage() throws Exception {
    final String src = fixture.src("integers");
    try (QryFixture.ColumnSession session = fixture.openColumns("integers")) {
      session.route(FilteredNumberAggregates.query("sum", src, "$r.x ge 100"));
      final String second = FilteredNumberAggregates.query("sum", src, "$r.x ge 200");
      final WorkReport work = WorkCapture.of(FILTERED_AGGREGATE_PAGES, EngineWorkCounters.SCRATCH_READ_BORROWS)
                                         .run(() -> session.route(second));
      work.assertAtLeast(FILTERED_AGGREGATE_PAGES, pages("integers"), "the second filter is another scan")
          .assertZero(EngineWorkCounters.SCRATCH_READ_BORROWS, "its columns are cached by the first one");
    }
  }

  @Test
  void aNewExecutorReadsNoPageThatIsAlreadyCached() throws Exception {
    cold("integers", 1, false); // leaves every record page cached
    final String query = FilteredNumberAggregates.query("sum", fixture.src("integers"), "$r.x ge 100");
    final WorkReport records = WorkCapture.of(EngineWorkCounters.SCRATCH_READ_BORROWS)
                                          .run(() -> fixture.routeWithColumns("integers", -1, query, 1, false));
    final WorkReport columns = WorkCapture.of(EngineWorkCounters.SCRATCH_READ_BORROWS)
                                          .run(() -> fixture.routeWithColumns("integers", -1, query, 1, true));
    columns.assertExactly(EngineWorkCounters.SCRATCH_READ_BORROWS, records.of(EngineWorkCounters.SCRATCH_READ_BORROWS),
        "the columns of a cached page must come from that page");
  }
}
