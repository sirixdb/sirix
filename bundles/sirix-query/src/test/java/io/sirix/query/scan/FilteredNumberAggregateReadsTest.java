package io.sirix.query.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.pax.RegionTable;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.FilteredNumberAggregates.Pages;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * What a filtered aggregate asks of its storage reader: no records of a page its columns answer, no
 * prefetch that an answer from columns would waste, each remaining page prefetched once when the
 * columns do not answer, and every column page it read released.
 */
@Isolated
@Verifies("QRY-905")
final class FilteredNumberAggregateReadsTest {

  private static final String RESOURCE = "r";
  private static final int RECORDS = 6_000;
  private static final int PREFETCH_BATCH = 4;
  /** Pages that fall back before a lone worker reads records only. */
  private static final int DECLINES_BEFORE_STOP = 5;
  private static final PredicateNode FROM_100 = new PredicateNode.NumCmp("x", "ge", 100L);

  @TempDir
  Path dir;

  private QryFixture fixture;

  @AfterEach
  void dropFixture() {
    fixture.drop();
  }

  private void store(final VersioningType versioning, final IntFunction<String> value) throws Exception {
    fixture = new QryFixture(dir, "db", versioning, null, true).withoutPathStatistics();
    final List<String> records = new ArrayList<>(RECORDS);
    for (int i = 0; i < RECORDS; i++) {
      records.add("{\"id\":" + i + "," + value.apply(i) + "}");
    }
    fixture.store(RESOURCE, "[" + String.join(",", records) + "]");
  }

  private static String integers(final int i) {
    return "\"x\":" + i * 31 % 400;
  }

  private static String fractions(final int i) {
    return "\"x\":" + i * 31 % 400 + ".5";
  }

  private long pages() {
    return fixture.maxNodeKey(RESOURCE) / 1024 + 1;
  }

  /** What one cold sum on one thread did. */
  private record Scan(Pages pages, RecordingSession reads) {
  }

  private interface Setup {
    void prepare(RecordingSession reads, SirixVectorizedExecutor executor);
  }

  private Scan sum(final boolean columns, final Setup setup) throws Exception {
    final Outcome expected =
        fixture.interpreter(FilteredNumberAggregates.query("sum", fixture.src(RESOURCE), "$r.x ge 100"));
    Databases.clearGlobalCaches();
    try (BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RESOURCE)) {
      final RecordingSession reads = new RecordingSession(session, PREFETCH_BATCH);
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(reads.session, session.getMostRecentRevisionNumber(), 1);
      final Pages before = Pages.now();
      try {
        executor.setRegionOnlyCountEnabled(columns);
        setup.prepare(reads, executor);
        assertEquals(expected,
            Outcome.of(executor.executePredicateAggregate(null, new String[] {"[]"}, FROM_100, "sum", "x")));
      } finally {
        executor.close();
      }
      return new Scan(Pages.now().since(before), reads);
    }
  }

  private Scan sum(final boolean columns) throws Exception {
    return sum(columns, (_, _) -> {
    });
  }

  /** The aggregate without a filter shares the accumulator and still reads number columns only. */
  @Test
  void theUnfilteredAggregateIsStillAnsweredFromTheNumberColumns() throws Exception {
    store(VersioningType.FULL, FilteredNumberAggregateReadsTest::integers);
    try (BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RESOURCE)) {
      for (final String function : FilteredNumberAggregates.FUNCTIONS) {
        final Outcome expected =
            fixture.interpreter(function + "(for $r in " + fixture.src(RESOURCE) + " return $r.x)");
        Databases.clearGlobalCaches();
        final RecordingSession reads = new RecordingSession(session, 0);
        final SirixVectorizedExecutor executor =
            new SirixVectorizedExecutor(reads.session, session.getMostRecentRevisionNumber(), 1);
        try {
          assertEquals(expected, Outcome.of(executor.executeAggregate(null, new String[] {"[]"}, function, "x")),
              function);
        } finally {
          executor.close();
        }
        assertEquals(List.of(), reads.recordReads, function + ": record pages read");
      }
    }
  }

  private static List<Long> pageRange(final long from, final long to) {
    return LongStream.range(from, to).boxed().toList();
  }

  private static void assertReleased(final List<RegionsOnlyPage> read) {
    for (final RegionsOnlyPage page : read) {
      assertNull(page.nameKeyPayload(), "page " + page.getPageKey() + " still holds its columns");
    }
  }

  /**
   * The column pages a scan has to release. Opening the resource caches its first page, whose columns
   * belong to that cached page.
   */
  private static List<RegionsOnlyPage> columnPages(final RecordingSession reads) {
    final List<RegionsOnlyPage> pages = new ArrayList<>();
    for (final RecordingSession.ColumnRead read : reads.columnReads) {
      if (read.page() != 0L && read.columns() != null) {
        pages.add(read.columns());
      }
    }
    assertTrue(!pages.isEmpty(), "fixture: column pages were read");
    return pages;
  }

  @Test
  void pagesOfIntegersAreReadAsColumnsOnly() throws Exception {
    store(VersioningType.FULL, FilteredNumberAggregateReadsTest::integers);
    final Scan scan = sum(true);
    assertEquals(new Pages(pages(), 0L, 0L, 0L), scan.pages());
    assertEquals(pageRange(0L, pages()),
        scan.reads().columnReads.stream().map(RecordingSession.ColumnRead::page).toList(), "each page once");
    assertEquals(List.of(), scan.reads().recordReads, "record pages read");
    assertEquals(List.of(), scan.reads().prefetched, "record pages prefetched for nothing");
    for (final RecordingSession.ColumnRead read : scan.reads().columnReads) {
      assertEquals(RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_DOUBLE),
          read.deferred(), "the numbers stay compressed until the bounds of the page leave it undecided, and nothing"
              + " asks for the doubles");
    }
    assertReleased(columnPages(scan.reads()));
  }

  @Test
  void aPageWithoutTheFieldIsNotReadAsRecords() throws Exception {
    store(VersioningType.FULL, i -> i < RECORDS / 2
        ? integers(i)
        : "\"y\":1");
    final Scan scan = sum(true);
    assertEquals(pages(), scan.pages().served());
    assertEquals(List.of(), scan.reads().recordReads, "record pages read");
  }

  @Test
  void recordPagesArePrefetchedOnceTheColumnsAreGivenUp() throws Exception {
    store(VersioningType.FULL, FilteredNumberAggregateReadsTest::fractions);
    assertTrue(pages() > DECLINES_BEFORE_STOP + 2 * PREFETCH_BATCH, "fixture: several prefetches");
    final Scan scan = sum(true);
    assertEquals(DECLINES_BEFORE_STOP, scan.pages().declined());
    assertEquals(pageRange(DECLINES_BEFORE_STOP - 1L, pages()), scan.reads().prefetched,
        "from the page that ended the attempts on, each page once");
    assertEquals(pageRange(0L, pages()), scan.reads().recordReads, "each page once");
    assertReleased(columnPages(scan.reads()));
  }

  @Test
  void withoutColumnsEveryRecordPageIsPrefetchedOnce() throws Exception {
    store(VersioningType.FULL, FilteredNumberAggregateReadsTest::integers);
    final Scan scan = sum(false);
    assertEquals(pageRange(0L, pages()), scan.reads().prefetched);
    assertEquals(pageRange(0L, pages()), scan.reads().recordReads);
    assertEquals(List.of(), scan.reads().columnReads);
  }

  @Test
  void fragmentsAreReleasedAndCountedAsMerged() throws Exception {
    store(VersioningType.INCREMENTAL, i -> i < RECORDS / 2
        ? integers(i)
        : "\"y\":1");
    fixture.update("for $r in " + fixture.src(RESOURCE)
        + " where $r.id mod 50 = 0 return replace json value of $r.id with $r.id + 1");
    final Scan scan = sum(true);
    assertEquals(pages(), scan.pages().served());
    // The first page is merged when the resource is opened, and served from the cache.
    assertEquals(pages() - 1L, scan.reads().fragmentReads.size(), "fixture: every page is stored in fragments");
    assertEquals(pages() - 1L, scan.pages().merged(), "pages with and without the field");
    assertEquals(List.of(), scan.reads().recordReads, "record pages read");
    for (final List<RegionsOnlyPage> fragments : scan.reads().fragmentReads) {
      assertReleased(fragments);
    }
  }

  /** A newer revision retires the executor of the older one, whose scan still runs to its end. */
  @Test
  void anExecutorRetiredDuringItsScanKeepsNoPage() throws Exception {
    store(VersioningType.FULL, FilteredNumberAggregateReadsTest::integers);
    final Scan scan = sum(true, (reads, executor) -> reads.beforeColumnRead(() -> {
      if (reads.columnReads.isEmpty()) {
        executor.retireAsync();
      } else if (reads.columnReads.size() > 1) {
        assertReleased(columnPages(reads));
      }
    }));
    assertEquals(pages(), scan.pages().served());
    assertReleased(columnPages(scan.reads()));
  }
}
