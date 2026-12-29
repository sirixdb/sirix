/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.io.StorageType;
import io.sirix.query.scan.FilteredNumberAggregates;
import io.sirix.query.scan.QryFixture;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * QRY-905's allocation budget for whole queries, in bytes: a filtered aggregate allocates nothing
 * for a page whose columns the executor holds, a bounded amount for a page it reads, and never more
 * than the record route does for the same query.
 *
 * <p>
 * It counts all threads of the JVM and takes the least of many runs. Other threads can only add to
 * a run, and so does vector code that is not compiled yet: the lookup of a field name on a page,
 * which the filtered count shares, creates an object for each vector until then. A test therefore
 * repeats its query until the bound holds, and fails when that takes more than {@link #MOST_RUNS}
 * runs.
 */
@Isolated
@Verifies("QRY-905")
final class FilteredNumberAggregateAllocationBudgetTest {

  private static final int ONE_PAGE = 100;
  private static final int MANY_PAGES = 20_000;
  private static final int SLOTS_PER_PAGE = 1_024;
  /** Several times the runs after which every loop is compiled; a run takes about a millisecond. */
  private static final int MOST_RUNS = 2_000;
  /** Runs of the control, which needs no more than a settled figure. */
  private static final int CONTROL_RUNS = 50;
  /** A query over many cached pages may cost this much more than over one, whatever their number. */
  private static final long CACHED_PAGES_BYTES = 4L * 1024;
  /** What reading the columns of one page may allocate. */
  private static final long READ_PAGE_BYTES = 3L * 1024;

  @TempDir
  static Path dir;

  private static QryFixture fixture;

  @BeforeAll
  static void storeFixtures() throws Exception {
    fixture = new QryFixture(dir, "allocation-db", VersioningType.FULL, StorageType.FILE_CHANNEL, true);
    // Names of one length, so that the texts of two queries allocate the same.
    store("one.", ONE_PAGE);
    store("many", MANY_PAGES);
  }

  @AfterAll
  static void dropDatabase() {
    fixture.drop();
  }

  private static void store(final String resource, final int records) throws Exception {
    final List<String> json = new ArrayList<>(records);
    for (int i = 0; i < records; i++) {
      json.add("{\"id\":" + i + ",\"name\":\"n" + i % 100 + "\",\"x\":" + i * 31 % 1_000 + "}");
    }
    fixture.store(resource, "[" + String.join(",", json) + "]");
  }

  private static long pages(final String resource) {
    return fixture.maxNodeKey(resource) / SLOTS_PER_PAGE + 1;
  }

  private static String query(final String function, final String resource, final int from, final int to) {
    return FilteredNumberAggregates.query(function, fixture.src(resource), "$r.x ge " + from + " and $r.x lt " + to);
  }

  private static ThreadMXBean threads() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(threads.isThreadAllocatedMemorySupported(), "thread allocation accounting unsupported");
    return threads;
  }

  @ParameterizedTest
  @ValueSource(strings = {"sum", "avg", "min", "max"})
  void aCachedPageAllocatesNothing(final String function) throws Exception {
    final long one = cached(function, "one.", CONTROL_RUNS, 0L);
    final long many = cached(function, "many", MOST_RUNS, one + CACHED_PAGES_BYTES);
    assertTrue(many - one <= CACHED_PAGES_BYTES,
        function + " over " + pages("many") + " cached pages allocates " + many + " bytes, over one page " + one);
  }

  /**
   * The least bytes of a query over cached columns; stops once they are at most {@code enough}. Every
   * run has another filter, because the executor remembers its answers.
   */
  private static long cached(final String function, final String resource, final int runs, final long enough)
      throws Exception {
    final ThreadMXBean threads = threads();
    long least = Long.MAX_VALUE;
    try (QryFixture.ColumnSession session = fixture.openColumns(resource)) {
      final String first = query(function, resource, 100, 600);
      assertEquals(fixture.interpreter(first), session.route(first), first);
      for (int run = 1; run <= runs && least > enough; run++) {
        final String query = query(function, resource, 100 + run % 400, 600 + run / 400);
        final long before = threads.getTotalThreadAllocatedBytes();
        session.route(query);
        least = Math.min(least, threads.getTotalThreadAllocatedBytes() - before);
      }
    }
    return least;
  }

  @Test
  void aPageThatIsReadAllocatesLessThanItsRecordsDo() throws Exception {
    final long pages = pages("many") - pages("one.");
    final long one = cold("one.", true, CONTROL_RUNS, 0L);
    final long many = cold("many", true, MOST_RUNS, one + pages * READ_PAGE_BYTES);
    assertTrue(many - one <= pages * READ_PAGE_BYTES,
        "columns: " + (many - one) + " bytes for " + pages + " more pages, at most " + READ_PAGE_BYTES + " each");
    final long records = cold("many", false, CONTROL_RUNS, 0L);
    assertTrue(many <= records, "columns allocate " + many + " bytes, the records of the same query " + records);
  }

  /** As {@link #cached}, with empty caches and a new executor for every run. */
  private static long cold(final String resource, final boolean columns, final int runs, final long enough)
      throws Exception {
    final ThreadMXBean threads = threads();
    final String query = query("sum", resource, 100, 600);
    final Outcome expected = fixture.interpreter(query);
    long least = Long.MAX_VALUE;
    for (int run = 0; run < runs && least > enough; run++) {
      Databases.clearGlobalCaches();
      final long before = threads.getTotalThreadAllocatedBytes();
      final Outcome answer = fixture.routeWithColumns(resource, -1, query, 1, columns);
      least = Math.min(least, threads.getTotalThreadAllocatedBytes() - before);
      assertEquals(expected, answer, query);
    }
    return least;
  }
}
