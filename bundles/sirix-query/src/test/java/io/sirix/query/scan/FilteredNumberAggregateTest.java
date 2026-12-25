/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static io.sirix.query.scan.FilteredNumberAggregates.FUNCTIONS;
import static io.sirix.query.scan.FilteredNumberAggregates.cold;
import static io.sirix.query.scan.FilteredNumberAggregates.coldCount;
import static io.sirix.query.scan.FilteredNumberAggregates.query;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.access.Databases;
import io.sirix.page.pax.NumberRegion;
import io.sirix.query.scan.FilteredNumberAggregates.Pages;
import io.sirix.query.scan.FilteredNumberAggregates.Run;
import io.sirix.query.scan.QryFixture.Outcome;
import io.sirix.spec.Verifies;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@code sum}, {@code min}, {@code max}, {@code avg} and {@code count} over a field that the same
 * field filters: which pages the number column answers, which fall back to their records, and that
 * the result is the record route's, and the interpreter's, either way.
 */
@Isolated
@Verifies("QRY-906")
@Verifies("QRY-907")
@Verifies("QRY-903")
final class FilteredNumberAggregateTest {

  private static final String RESOURCE = "r";
  private static final int RECORDS = 3_000;
  private static final Pages NOT_THIS_ROUTE = new Pages(0L, 0L, 0L, 0L);

  @TempDir
  Path dir;

  private QryFixture fixture;

  @BeforeEach
  void createFixture() {
    fixture = new QryFixture(dir, "db");
  }

  @AfterEach
  void dropFixture() {
    NumberRegion.clearDeltaWriteOverride();
    fixture.drop();
  }

  private void store(final int records, final IntFunction<String> record) throws Exception {
    final List<String> all = new ArrayList<>(records);
    for (int i = 0; i < records; i++) {
      all.add(record.apply(i));
    }
    fixture.store(RESOURCE, "[" + String.join(",", all) + "]");
  }

  /** {@code {"x": value}} for each value, a filler field between them. */
  private void storeValues(final List<String> values) throws Exception {
    store(values.size(), i -> "{\"id\":" + i % 7 + ",\"x\":" + values.get(i) + "}");
  }

  private long pages() {
    return fixture.maxNodeKey(RESOURCE) / 1024 + 1;
  }

  private static List<String> randomIntegers(final int n, final int bound) {
    final Random random = new Random(11);
    final List<String> values = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      values.add(Integer.toString(random.nextInt(2 * bound) - bound));
    }
    return values;
  }

  /** Column route, record route and interpreter agree; the column route's pages are returned. */
  private Pages assertAgree(final String function, final String filter, final int threads) throws Exception {
    return assertAgree(query(function, fixture.src(RESOURCE), filter), threads);
  }

  private Pages assertAgree(final String query, final int threads) throws Exception {
    final Outcome expected = fixture.interpreter(query);
    final Run records = cold(fixture, RESOURCE, -1, query, threads, false);
    assertEquals(expected, records.outcome(), "record route: " + query);
    assertEquals(NOT_THIS_ROUTE, records.pages(), "switched off: " + query);
    final Run columns = cold(fixture, RESOURCE, -1, query, threads, true);
    assertEquals(expected, columns.outcome(), "column route: " + query);
    return columns.pages();
  }

  /** The same for {@code count}, over a closed interval. */
  private Pages assertCountAgrees(final long lo, final long hi, final int threads) throws Exception {
    final Outcome expected =
        fixture.interpreter(query("count", fixture.src(RESOURCE), "$r.x ge " + lo + " and $r.x le " + hi));
    final Run records = coldCount(fixture, RESOURCE, -1, lo, hi, threads, false);
    assertEquals(expected, records.outcome(), "record route: count [" + lo + ", " + hi + "]");
    assertEquals(NOT_THIS_ROUTE, records.pages());
    final Run columns = coldCount(fixture, RESOURCE, -1, lo, hi, threads, true);
    assertEquals(expected, columns.outcome(), "column route: count [" + lo + ", " + hi + "]");
    return columns.pages();
  }

  private void assertEveryPageServed(final Pages pages, final String what) {
    assertEquals(pages(), pages.served(), what + ": " + pages);
    assertEquals(0L, pages.declined(), what + ": " + pages);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void everyFunctionIsAnsweredFromTheNumberColumn(final int threads) throws Exception {
    storeValues(randomIntegers(RECORDS, 500));
    for (final String filter : new String[] {"$r.x ge -100 and $r.x le 250", "$r.x gt 17", "$r.x lt -17", "$r.x eq 3",
        "$r.x ge -100.5 and $r.x lt 99.5", "$r.x gt 1.5e0", "$r.x gt 5 and $r.x lt 6", "$r.x gt 5000", "$r.x lt 5000",
        "-100 le $r.x and $r.x > 7"}) {
      for (final String function : FUNCTIONS) {
        assertEveryPageServed(assertAgree(function, filter, threads), function + " " + filter);
      }
    }
  }

  /** An occurrence is counted, not a record: one without the field has none. */
  @Test
  void aCountOfTheFilteredFieldIsAnsweredFromTheNumberColumn() throws Exception {
    store(RECORDS, i -> i % 3 == 0
        ? "{\"id\":" + i + "}"
        : "{\"id\":" + i + ",\"x\":" + i * 31 % 400 + "}");
    assertEveryPageServed(assertCountAgrees(100L, 250L, 2), "some");
    assertEveryPageServed(assertCountAgrees(0L, 399L, 1), "all");
    assertEveryPageServed(assertCountAgrees(400L, Long.MAX_VALUE, 1), "none");
    assertEveryPageServed(assertCountAgrees(7L, 6L, 1), "empty interval");
  }

  /** Counting fractions and doubles is exact on the record route, and needs no order. */
  @Test
  void aCountIncludesTheFractionsOfAPageThatFallsBack() throws Exception {
    final List<String> values = randomIntegers(RECORDS, 500);
    values.set(20, "101.25");
    values.set(RECORDS / 2, "1.0125e2");
    storeValues(values);
    assertEquals(2L, assertCountAgrees(100L, 250L, 1).declined());
  }

  @Test
  void theBoundsOfAPageSettleItWhereTheyDecideTheAnswer() throws Exception {
    // 400 records a value: most pages hold one block and lie wholly inside or outside the interval.
    final Random random = new Random(3);
    store(RECORDS, i -> "{\"id\":" + i % 7 + ",\"x\":" + (i / 400 * 1000 + random.nextInt(900)) + "}");
    final String filter = "$r.x ge 2000 and $r.x lt 5000";
    final Pages sum = assertAgree("sum", filter, 1);
    final Pages min = assertAgree("min", filter, 1);
    assertEveryPageServed(sum, "sum");
    assertEveryPageServed(min, "min");
    assertTrue(sum.fromBounds() > 0, "pages without a match need no values: " + sum);
    assertTrue(min.fromBounds() > sum.fromBounds(), "pages of matches need no values without a sum: " + min);
    assertEquals(min.fromBounds(), assertAgree("max", filter, 1).fromBounds());
    assertEquals(min.fromBounds(), assertCountAgrees(2_000L, 4_999L, 1).fromBounds());
    assertEquals(sum.fromBounds(), assertAgree("avg", filter, 1).fromBounds());
  }

  @Test
  void recordsWithoutTheFieldContributeNothing() throws Exception {
    store(RECORDS, i -> i % 3 == 0
        ? "{\"id\":" + i + "}"
        : "{\"id\":" + i + ",\"x\":" + i * 31 % 400 + "}");
    for (final String function : FUNCTIONS) {
      assertEveryPageServed(assertAgree(function, "$r.x ge 100", 2), function);
    }
  }

  @Test
  void aPageWithoutTheFieldIsNotRead() throws Exception {
    store(RECORDS, i -> i < 100 || i > 2_900
        ? "{\"id\":" + i + ",\"x\":" + i % 50 + "}"
        : "{\"id\":" + i + ",\"y\":1}");
    final Pages pages = assertAgree("sum", "$r.x gt 10", 1);
    assertEquals(0L, pages.declined(), pages.toString());
    assertTrue(pages.served() > 0, pages.toString());
  }

  /**
   * As {@link #assertAgree}, except that an integer extreme of a mixed column may come back as an
   * {@code xs:decimal}, as it does without this route.
   */
  private Pages assertValueAgrees(final String function, final String filter) throws Exception {
    final String query = query(function, fixture.src(RESOURCE), filter);
    final Outcome expected = fixture.interpreter(query);
    final Run records = cold(fixture, RESOURCE, -1, query, 1, false);
    final Run columns = cold(fixture, RESOURCE, -1, query, 1, true);
    assertEquals(expected.value(), records.outcome().value(), "record route: " + query);
    assertEquals(records.outcome(), columns.outcome(), "column route: " + query);
    return columns.pages();
  }

  /** One odd value among integers sends exactly its page to the records. */
  @ParameterizedTest
  @ValueSource(strings = {"101.25", "1.0125e2", "9223372036854775808", "-9223372036854775809"})
  void oneOddValueSendsItsPageToTheRecords(final String odd) throws Exception {
    final List<String> values = randomIntegers(RECORDS, 500);
    values.set(RECORDS / 2, odd);
    storeValues(values);
    for (final String function : FUNCTIONS) {
      for (final String filter : new String[] {"$r.x ge 100", "$r.x lt 200", "$r.x gt 5000", "$r.x lt 101.5"}) {
        final Pages pages = assertValueAgrees(function, filter);
        assertEquals(new Pages(pages() - 1, 0L, 0L, 1L),
            new Pages(pages.served(), 0L, pages.merged(), pages.declined()), function + " " + filter);
      }
    }
  }

  @Test
  void aNullIsNoValue() throws Exception {
    final List<String> values = randomIntegers(RECORDS, 500);
    values.set(RECORDS / 2, "null");
    storeValues(values);
    for (final String function : FUNCTIONS) {
      assertAgree(function, "$r.x lt 200", 1);
    }
  }

  /** The interpreter raises a type error here; the executor skips the value on both routes. */
  @ParameterizedTest
  @ValueSource(strings = {"\"150\"", "true", "{\"y\":150}"})
  void aValueThatIsNoNumberIsSkippedOnBothRoutes(final String odd) throws Exception {
    final List<String> values = randomIntegers(RECORDS, 500);
    values.set(RECORDS / 2, "50");
    storeValues(values);
    fixture.store("odd", "[" + String.join(",", oddAmong(values, odd)) + "]");
    for (final String function : FUNCTIONS) {
      final Outcome expected = fixture.interpreter(query(function, fixture.src(RESOURCE), "$r.x ge 100"));
      final String query = query(function, fixture.src("odd"), "$r.x ge 100");
      final Run records = cold(fixture, "odd", -1, query, 1, false);
      final Run columns = cold(fixture, "odd", -1, query, 1, true);
      assertEquals(expected, records.outcome(), query);
      assertEquals(expected, columns.outcome(), query);
      assertEquals(1L, columns.pages().declined(), columns.toString());
    }
  }

  private static List<String> oddAmong(final List<String> values, final String odd) {
    final List<String> records = new ArrayList<>(values.size());
    for (int i = 0; i < values.size(); i++) {
      records.add("{\"id\":" + i % 7 + ",\"x\":" + (i == values.size() / 2
          ? odd
          : values.get(i)) + "}");
    }
    return records;
  }

  @Test
  void theSameNameUnderAnotherPathIsNotAggregated() throws Exception {
    store(RECORDS, i -> i % 500 == 0
        ? "{\"x\":" + i % 90 + ",\"o\":{\"x\":77}}"
        : "{\"x\":" + i % 90 + ",\"o\":{\"z\":77}}");
    for (final String function : FUNCTIONS) {
      final Pages pages = assertAgree(function, "$r.x ge 40", 1);
      assertTrue(pages.declined() > 0, "a page with both paths cannot be proved complete: " + pages);
    }
    assertAgree("sum(for $r in " + fixture.src(RESOURCE) + " where $r.o.x ge 40 return $r.o.x)", 1);
  }

  /**
   * Both routes aggregate each occurrence once, with its own value; the interpreter reads the first
   * only.
   */
  @Test
  void aRepeatedNameContributesEachOfItsOwnValues() throws Exception {
    store(RECORDS, i -> "{\"x\":" + i % 10 + ",\"id\":" + i % 5 + ",\"x\":" + (100 + i % 10) + "}");
    long expected = 0L;
    for (int i = 0; i < RECORDS; i++) {
      expected += (i % 10 >= 5
          ? i % 10
          : 0) + 100 + i % 10;
    }
    final String query = query("sum", fixture.src(RESOURCE), "$r.x ge 5");
    final Run columns = cold(fixture, RESOURCE, -1, query, 2, true);
    assertEquals(Outcome.integer(expected), columns.outcome());
    assertEquals(0L, columns.pages().declined(), columns.toString());
    assertEquals(columns.outcome(), cold(fixture, RESOURCE, -1, query, 2, false).outcome());
  }

  @ParameterizedTest
  @ValueSource(strings = {"9223372036854775807", "-9223372036854775807"})
  void aSumOutsideTheRangeOfALongIsExact(final String extreme) throws Exception {
    final List<String> values = randomIntegers(2_000, 500);
    for (int i = 0; i < values.size(); i += 2) {
      values.set(i, extreme);
    }
    storeValues(values);
    for (final String function : FUNCTIONS) {
      for (final String filter : new String[] {"$r.x gt 100", "$r.x lt -100", "$r.x ge -9223372036854775807",
          "$r.x eq " + extreme}) {
        assertEveryPageServed(assertAgree(function, filter, 2), function + " " + filter);
      }
    }
  }

  /** Everything below x starts at the smallest long, and everything above it ends at the largest. */
  @Test
  void openIntervalsReachTheEndsOfTheLongRange() throws Exception {
    final List<String> values = new ArrayList<>();
    for (int i = 0; i < 500; i++) {
      Collections.addAll(values, "-9223372036854775807", "-1", "0", "1", "9223372036854775806", "9223372036854775807");
    }
    storeValues(values);
    for (final String literal : new String[] {"-9223372036854775808", "-9223372036854775807", "0",
        "9223372036854775806", "9223372036854775807"}) {
      for (final String op : new String[] {"lt", "le", "gt", "ge", "eq"}) {
        for (final String function : FUNCTIONS) {
          assertEveryPageServed(assertAgree(function, "$r.x " + op + ' ' + literal, 1), op + ' ' + literal);
        }
      }
    }
  }

  /** The number column leaves the smallest long out, so its page cannot be proved complete. */
  @Test
  void aStoredSmallestLongSendsItsPageToTheRecords() throws Exception {
    final List<String> values = randomIntegers(RECORDS, 500);
    values.set(RECORDS / 2, "-9223372036854775808");
    storeValues(values);
    for (final String function : FUNCTIONS) {
      for (final String filter : new String[] {"$r.x le 100", "$r.x eq -9223372036854775808", "$r.x gt 100"}) {
        final Pages pages = assertAgree(function, filter, 1);
        assertEquals(1L, pages.declined(), function + " " + filter);
        assertEquals(pages() - 1, pages.served(), function + " " + filter);
      }
    }
  }

  @Test
  void aConstantColumnIsServed() throws Exception {
    storeValues(Collections.nCopies(RECORDS, "42"));
    for (final String function : FUNCTIONS) {
      assertEveryPageServed(assertAgree(function, "$r.x ge 42", 1), function);
      assertEveryPageServed(assertAgree(function, "$r.x gt 42", 1), function);
    }
  }

  @Test
  void aColumnTheKernelDoesNotReadFallsBack() throws Exception {
    NumberRegion.setDeltaWriteEnabled(true);
    store(RECORDS, i -> "{\"x\":" + (1_000_000L + i * 1_000L) + "}");
    final Pages pages = assertAgree("sum", "$r.x ge 2500000 and $r.x lt 3500000", 1);
    assertTrue(pages.declined() > 0, "ascending values are delta-encoded: " + pages);
    assertTrue(pages.fromBounds() > 0, "their bounds still settle a page without a match: " + pages);
  }

  @ParameterizedTest
  @ValueSource(strings = {"sum(for $r in SRC where $r.x ge 100 and $r.id ge 3 return $r.x)",
      "sum(for $r in SRC where $r.id ge 3 return $r.x)",
      "sum(for $r in SRC where $r.x lt 10 or $r.x gt 100 return $r.x)",
      "sum(for $r in SRC where not($r.x lt 10) return $r.x)", "count(for $r in SRC where $r.x ge 100 return $r)",
      "count(for $r in SRC where $r.x ge 100 return $r.id)", "sum(for $r in SRC return $r.x)"})
  void everyOtherShapeKeepsItsRoute(final String query) throws Exception {
    storeValues(randomIntegers(RECORDS, 500));
    assertEquals(NOT_THIS_ROUTE, assertAgree(query.replace("SRC", fixture.src(RESOURCE)), 1), query);
  }

  @Test
  void anAbsentFieldAndAnUnmatchableFieldNameGiveTheEmptyResult() throws Exception {
    storeValues(randomIntegers(200, 500));
    for (final String function : FUNCTIONS) {
      assertEquals(NOT_THIS_ROUTE,
          assertAgree(function + "(for $r in " + fixture.src(RESOURCE) + " where $r.none ge 1 return $r.none)", 1));
    }
  }

  @Test
  void theNextQueryOfTheSameExecutorScansTheSamePages() throws Exception {
    store(RECORDS, i -> i < 1_500
        ? "{\"id\":" + i + ",\"x\":" + i * 31 % 400 + "}"
        : "{\"id\":" + i + ",\"y\":1}");
    final String src = fixture.src(RESOURCE);
    final String first = query("sum", src, "$r.x ge 100");
    final String second = query("sum", src, "$r.x ge 200");
    final Outcome expected = fixture.interpreter(second);
    try (QryFixture.ColumnSession session = fixture.openColumns(RESOURCE)) {
      session.route(first);
      final Pages before = Pages.now();
      assertEquals(expected, session.route(second));
      final Pages pages = Pages.now().since(before);
      assertEquals(0L, pages.declined(), pages.toString());
      assertTrue(pages.served() < pages(), "pages without the field are left out of the second scan: " + pages);
    }
  }

  /** A page keeps no list of its field names once it holds more than 255 of them. */
  @Test
  void aPageWithTooManyFieldNamesFallsBack() throws Exception {
    store(1_200, i -> "{\"n" + i + "\":" + i + ",\"x\":" + i * 31 % 400 + "}");
    for (final String function : FUNCTIONS) {
      // The last page is not full and stays below the limit.
      assertEquals(new Pages(1L, 0L, 0L, pages() - 1L), assertAgree(function, "$r.x ge 100", 1), function);
    }
  }

  /** The integers of a mixed field stand in the number column, its fractions beside it. */
  @Test
  void aPageOfFractionsOnlyFallsBack() throws Exception {
    store(1_200, i -> "{\"name\":\"n\",\"x\":" + i % 400 + ".5}");
    for (final String function : FUNCTIONS) {
      final Pages pages = assertAgree(function, "$r.x ge 100", 1);
      assertTrue(pages.declined() > 0 && pages.served() == 0, function + ": " + pages);
    }
  }

  /** The bounds decide an interval that ends exactly on them. */
  @Test
  void anIntervalOfExactlyThePagesBoundsNeedsNoValues() throws Exception {
    storeValues(randomIntegers(200, 50).stream()
                                       .map(v -> v.equals("0")
                                           ? "1"
                                           : v)
                                       .toList());
    final long min = Long.parseLong(fixture.interpreter("min(" + allValues() + ")").value());
    final long max = Long.parseLong(fixture.interpreter("max(" + allValues() + ")").value());
    assertEquals(1L, pages(), "fixture: one page");
    assertEquals(new Pages(1L, 1L, 0L, 0L), assertAgree("min", "$r.x ge " + min + " and $r.x le " + max, 1));
    assertEquals(new Pages(1L, 0L, 0L, 0L), assertAgree("min", "$r.x gt " + min + " and $r.x le " + max, 1));
    assertEquals(new Pages(1L, 0L, 0L, 0L), assertAgree("max", "$r.x ge " + min + " and $r.x lt " + max, 1));
    assertEquals(new Pages(1L, 0L, 0L, 0L), assertAgree("sum", "$r.x eq " + max, 1), "a match on the bound itself");
    assertEquals(new Pages(1L, 0L, 0L, 0L), assertAgree("sum", "$r.x eq " + min, 1), "a match on the bound itself");
  }

  private String allValues() {
    return "for $r in " + fixture.src(RESOURCE) + " return $r.x";
  }

  /**
   * Without a stored list of a path's pages the first scan reads all of them, whichever way each one
   * is answered, and the scans after it only those that hold the field.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"1 | sum | $r.x gt 900", "1 | min | $r.x ge 0", "1 | sum | $r.x ge 100", "1.5 | sum | $r.x ge 100"})
  void theFirstScanLearnsWhichPagesHoldTheField(final String odd, final String function, final String filter)
      throws Exception {
    fixture.withoutPathStatistics();
    storeWithAGap(odd);
    final long fallsBack = odd.equals("1")
        ? 0L
        : 1L;
    assertLaterScansSkipTheGap(query(function, fixture.src(RESOURCE), filter), fallsBack);
  }

  @Test
  void theFirstScanLearnsItFromFragmentsToo() throws Exception {
    fixture = new QryFixture(dir, "fragments", VersioningType.INCREMENTAL, null, true).withoutPathStatistics();
    storeWithAGap("1");
    fixture.update("for $r in " + fixture.src(RESOURCE)
        + " where $r.id mod 50 = 0 return replace json value of $r.id with $r.id + 1");
    final long merged = Pages.now().merged();
    assertLaterScansSkipTheGap(query("sum", fixture.src(RESOURCE), "$r.x ge 100"), 0L);
    assertTrue(Pages.now().merged() > merged, "fixture: pages stored in fragments");
  }

  /** The middle third of the records lacks {@code x}; {@code odd} is one of its values. */
  private void storeWithAGap(final String odd) throws Exception {
    store(RECORDS, i -> i < 1_000 || i >= 2_000
        ? "{\"id\":" + i + ",\"x\":" + (i == 10
            ? odd
            : i % 400) + "}"
        : "{\"id\":" + i + ",\"y\":1}");
  }

  private void assertLaterScansSkipTheGap(final String first, final long fallsBack) throws Exception {
    final String second = query("sum", fixture.src(RESOURCE), "$r.x ge 200");
    final Outcome firstExpected = fixture.interpreter(first);
    final Outcome secondExpected = fixture.interpreter(second);
    Databases.clearGlobalCaches();
    try (QryFixture.ColumnSession session = fixture.openColumns(RESOURCE)) {
      final Pages start = Pages.now();
      assertEquals(firstExpected.value(), session.route(first).value(), first);
      final Pages learning = Pages.now().since(start);
      assertEquals(pages(), learning.served() + fallsBack, "the first scan reads every page: " + learning);
      assertEquals(fallsBack, learning.declined(), "only the odd page falls back: " + learning);
      final Pages between = Pages.now();
      assertEquals(secondExpected.value(), session.route(second).value(), second);
      final Pages learned = Pages.now().since(between);
      assertEquals(fallsBack, learned.declined(), learned.toString());
      assertTrue(learned.served() < learning.served(), "pages without the field are left out: " + learned);
    }
  }

  /** Literals only a caller of the executor can pass; the planner admits finite ones. */
  @ParameterizedTest
  @ValueSource(strings = {"gt", "ge", "lt", "le", "eq"})
  void aLiteralWithoutAFiniteValueSelectsWhatTheRecordsSelect(final String op) throws Exception {
    storeValues(randomIntegers(RECORDS, 500));
    for (final double literal : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
      final PredicateNode alone = new PredicateNode.FpCmp("x", op, literal);
      for (final PredicateNode filter : List.of(alone,
          new PredicateNode.And(List.of(new PredicateNode.NumCmp("x", "ge", 100L), alone)))) {
        final Outcome records = fixture.aggregateWithColumns(RESOURCE, -1, filter, "sum", "x", 1, false);
        assertEquals(records, fixture.aggregateWithColumns(RESOURCE, -1, filter, "sum", "x", 1, true),
            filter.toString());
      }
    }
  }

  @Test
  void resettingTheCountersStartsThemFromZero() throws Exception {
    fixture = new QryFixture(dir, "counters", VersioningType.INCREMENTAL, null, true);
    storeWithAGap("1.5");
    fixture.update("for $r in " + fixture.src(RESOURCE)
        + " where $r.id mod 50 = 0 return replace json value of $r.id with $r.id + 1");
    cold(fixture, RESOURCE, -1, query("min", fixture.src(RESOURCE), "$r.x lt 0"), 1, true);
    fixture = new QryFixture(dir, "counters-full");
    storeValues(randomIntegers(RECORDS, 500));
    cold(fixture, RESOURCE, -1, query("min", fixture.src(RESOURCE), "$r.x lt 1000"), 1, true);
    final Pages counted = Pages.now();
    assertTrue(counted.served() > 0 && counted.fromBounds() > 0 && counted.merged() > 0 && counted.declined() > 0,
        counted.toString());
    SirixVectorizedExecutor.resetRegionOnlyCounters();
    assertEquals(NOT_THIS_ROUTE, Pages.now());
  }
}
