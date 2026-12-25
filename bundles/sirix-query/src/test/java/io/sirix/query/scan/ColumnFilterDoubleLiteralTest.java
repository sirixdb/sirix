/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.sirix.access.Databases;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A filtered count whose literal is an {@code xs:double}, or whose column holds a negative zero:
 * the number columns of a page must select the rows the interpreter selects.
 *
 * <p>
 * The language compares an {@code xs:double} with any other number as two doubles. Two different
 * integers, or two different decimals, can share one double, and negative zero orders below zero;
 * an interval over the exact stored values decides neither.
 */
@Verifies("QRY-904")
final class ColumnFilterDoubleLiteralTest {

  private static final String RESOURCE = "r";
  private static final String[] OPERATORS = {"gt", "ge", "lt", "le", "eq"};

  @TempDir
  Path dir;

  private QryFixture fixture;

  @BeforeEach
  void createFixture() {
    fixture = new QryFixture(dir, "db");
  }

  @AfterEach
  void dropFixture() {
    fixture.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {"9007199254740991e0", "9007199254740992e0", "9007199254740994e0", "9007199254740996e0",
      "-9007199254740992e0", "-9007199254740994e0"})
  void integersThatShareOneDoubleCompareAsDoubles(final String literal) throws Exception {
    final StringBuilder values = new StringBuilder();
    for (long i = -4; i <= 4; i++) {
      values.append((1L << 53) + i).append(',').append(-(1L << 53) + i).append(',');
    }
    store(values.append("0").toString());
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"-0.0e0", "0.0e0", "0", "0.0"})
  void zeroOfEitherSignOrdersAsTheLanguageOrdersIt(final String literal) throws Exception {
    store("-1,0,1");
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"-0.0e0", "0.0e0", "0", "0.0"})
  void storedNegativeZeroOrdersBelowZero(final String literal) throws Exception {
    store("-1.5e0,-0.0e0,0.0e0,1.5e0");
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @CsvSource({"1990.5e0, 1990.50000000000001;1990.49999999999999;1990.50000000000000",
      "4503599627370497.5e0, 4503599627370497.51;4503599627370497.50;4503599627370497.49",
      "9007199254740992e0, 9007199254740991.5;9007199254740992.5;9007199254740993.5"})
  void decimalsThatShareOneDoubleCompareAsDoubles(final String literal, final String values) throws Exception {
    store(values.replace(';', ','));
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"-0.0e0", "0.0e0", "0", "0.0"})
  void negativeZeroWrittenByAnUpdateOrdersBelowZero(final String literal) throws Exception {
    store("-1.5e0,0.5e0,1.5e0");
    final String doc = "jn:doc('" + fixture.db() + "','" + RESOURCE + "')";
    fixture.update("for $i in (1, 4, 7) return replace json value of " + doc + "[$i].x with -0.0e0");
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1990.5e0", "0.1e0"})
  void shortDecimalsCompareAsDoubles(final String literal) throws Exception {
    store("0.1,0.2,0.3,1990.5,1990.4,1990.6");
    assertEveryShapeAgrees(literal);
  }

  @Test
  void groupedCountsCompareAsDoubles() throws Exception {
    final StringBuilder values = new StringBuilder();
    for (long i = 0; i < 8; i++) {
      values.append((1L << 53) + i).append(',');
    }
    store(values.append("5").toString());
    final String query = "for $r in " + fixture.src(RESOURCE)
        + " where $r.x gt 9007199254740992e0 let $k := $r.x group by $k order by $k return {\"k\": $k, \"n\": count($r)}";
    final String counted = "sum(for $g in (" + query + ") return $g.n)";
    assertEquals(fixture.interpreter(counted), fixture.routeWithStartupSwitch(RESOURCE, -1, counted, 1), counted);
  }

  /** One comparison, a conjunction, a disjunction and a negation, each under every operator. */
  private void assertEveryShapeAgrees(final String literal) throws Exception {
    final StringBuilder wrong = new StringBuilder();
    for (final String op : OPERATORS) {
      for (final String where : new String[] {"$r.x " + op + ' ' + literal,
          "$r.x " + op + ' ' + literal + " and $r.x lt 1.0e17", "$r.x " + op + ' ' + literal + " or $r.x eq 77777",
          "not($r.x " + op + ' ' + literal + ')', "$r.x " + op + ' ' + literal + " and $r.y ge 0"}) {
        final String query = "count(for $r in " + fixture.src(RESOURCE) + " where " + where + " return $r)";
        final QryFixture.Outcome expected = fixture.interpreter(query);
        final QryFixture.Outcome actual = fixture.routeWithStartupSwitch(RESOURCE, -1, query, 1);
        if (!expected.equals(actual)) {
          wrong.append('\n')
               .append(where)
               .append(": interpreter ")
               .append(expected)
               .append(", columns ")
               .append(actual);
        }
      }
    }
    assertEquals("", wrong.toString());
  }

  /** 40 repetitions of {@code values}, one record each, all on few pages. */
  private void store(final String values) throws Exception {
    store(RESOURCE, values);
  }

  private void store(final String resource, final String values) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    final String[] each = values.split(",");
    for (int repetition = 0; repetition < 40; repetition++) {
      for (final String value : each) {
        json.append(json.length() == 1
            ? ""
            : ",")
            .append("{\"x\":")
            .append(value)
            .append(",\"y\":")
            .append(repetition)
            .append(",\"s\":\"")
            .append(repetition % 2 == 0
                ? 'a'
                : 'b')
            .append("\"}");
      }
    }
    fixture.store(resource, json.append(']').toString());
  }

  /**
   * The largest double below 2^63 and 2^63 itself: the ends of the long range share their doubles.
   */
  @ParameterizedTest
  @ValueSource(strings = {"9223372036854775807e0", "-9223372036854775808e0", "9223372036854774784e0",
      "-9223372036854774784e0", "1.0e300", "-1.0e300"})
  void theEndsOfTheLongRangeCompareAsDoubles(final String literal) throws Exception {
    store("9223372036854775807,9223372036854775000,9223372036854774000,0,-9223372036854775807,-9223372036854775000,"
        + "-9223372036854774000");
    assertEveryShapeAgrees(literal);
  }

  /** Close together, such values stay in a column that filters read; far apart they do not. */
  @ParameterizedTest
  @CsvSource({"9223372036854775807e0, 9223372036854775807;9223372036854775800;9223372036854775000",
      "9223372036854774784e0, 9223372036854775807;9223372036854775000;9223372036854774000",
      "-9223372036854775808e0, -9223372036854775807;-9223372036854775800;-9223372036854775000",
      "-9223372036854774784e0, -9223372036854775807;-9223372036854775000;-9223372036854774000"})
  void neighboursAtTheEndsOfTheLongRangeCompareAsDoubles(final String literal, final String values) throws Exception {
    store(values.replace(';', ','));
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"xs:double('INF')", "xs:double('-INF')", "xs:double('NaN')", "1.0e400", "-1.0e400"})
  void aLiteralWithoutAFiniteValueComparesAsADouble(final String literal) throws Exception {
    store("-1,0,1,2.5,1.5e0");
    assertEveryShapeAgrees(literal);
  }

  /** Two literals of different types on one field: each compares by its own rule. */
  @ParameterizedTest
  @ValueSource(strings = {"$r.x ge 1990.4 and $r.x lt 1990.55e0", "$r.x lt 1990.55e0 and $r.x ge 1990.4",
      "$r.x gt 1990.45e0 and $r.x le 1990.6", "$r.x ge 1990.4 or $r.x lt 0.15e0", "$r.x ge 5 and $r.x lt 1990.45e0"})
  void aDecimalAndADoubleLiteralFilterTogether(final String where) throws Exception {
    store("0.1,0.2,0.3,1990.5,1990.4,1990.6");
    assertCountAgrees(where);
    store("two", "1,7,1990,1991,2000");
    assertCountAgrees("two", where);
  }

  /** A decimal literal whose double is an integer it does not equal. */
  @ParameterizedTest
  @ValueSource(strings = {"$r.x le 999.99999999999999999999", "$r.x lt 1000.00000000000000000001",
      "$r.x le 999.99999999999999999999 and $r.y ge 0", "$r.x gt 19.99 and $r.y ge 0",
      "$r.x gt 19.99 and $r.x lt 1000"})
  void aDecimalLiteralBesideAnIntegerComparesExactly(final String where) throws Exception {
    store("1,19,20,999,1000,1001");
    assertCountAgrees(where);
  }

  /** The rule for doubles must not cost the ordinary filters their columns. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"1,5,10,11,300 | $r.x gt 10.5e0", "1,5,10,11,300 | $r.x eq 5.0e0",
          "1,5,10,11,300 | $r.x gt 10.5e0 and $r.x lt 1.0e2", "1,5,10,11,300 | $r.x lt 4.5e0 or $r.x gt 10.5e0",
          "1,5,10,11,300 | $r.x gt 10.5e0 and $r.y ge 0", "1,5,10,11,300 | $r.x eq 5.0e0 and $r.y ge 0",
          "1.5e0,2.5e0,-3.5e0 | $r.x gt 2.0e0", "1.5e0,2.5e0,-3.5e0 | $r.x ge 0.0e0", "1.5e0,2.5e0,-3.5e0 | $r.x lt 2",
          "1.5e0,2.5e0,-3.5e0 | $r.x lt -1.0e0 or $r.x gt 2.0e0", "1.5,2.5,3.25 | $r.x lt 2.45 or $r.x gt 3.05",
          "1.5,2.5,3.25 | $r.x gt 2.45", "1,2,3,2.5e0,3.5e0 | $r.x gt 2.0e0", "1,2,3,2.5e0,3.5e0 | $r.x ge 2",
          "1,2,3,2.5e0,3.5e0 | $r.x lt 1.5e0 or $r.x gt 2.5e0", "1,2,3,2.5,3.25 | $r.x lt 1.45 or $r.x gt 2.55",
          "1,2,3,2.5,3.25 | $r.x gt 2.45", "1.5e0,2.5e0,-3.5e0 | $r.x gt 2.0e0 and $r.y lt 30",
          "1.5,2.5,3.25 | $r.x gt 2.5 and $r.y lt 30", "1,2,3 | $r.s eq \"b\" and $r.y lt 30",
          "1,2,3 | not($r.s eq \"b\")", "1,2,3 | $r.s eq \"b\" or $r.y lt 10", "1.5,2.5,3.25 | not($r.x gt 2.45)",
          "1.5,2.5,3.25 | $r.x gt 2.45 or $r.y lt 10", "1.5e0,2.5e0,-3.5e0 | $r.x gt 2.0e0 or $r.y lt 10",
          "1.5e0,2.5e0,-3.5e0 | $r.x gt 2.5 and $r.y lt 30", "1.5e0,2.5e0,-3.5e0 | $r.x gt 2.5 or $r.y lt 10",
          "1.5e0,2.5e0,-3.5e0 | not($r.x gt 2.5)", "1.5,2.5,3.25 | $r.x gt 2.45e0", "1.5,2.5,3.25 | $r.x eq 2.5e0",
          "1,2,3,2.5,3.25 | $r.x gt 2.45e0 and $r.x le 3.25", "1.5,2.5,3.25 | $r.x lt 1.6e0 or $r.x gt 3.0e0",
          "1.5,2.5,3.25 | $r.x gt 2.45e0 and $r.y lt 30", "1.5,2.5,3.25 | not($r.x gt 2.45e0)",
          "1.5,2.5,3.25 | $r.x gt 2.4500000000000000000001"})
  void anOrdinaryFilterIsStillAnsweredFromTheColumns(final String values, final String where) throws Exception {
    store(values);
    final long served = SirixVectorizedExecutor.regionOnlyPagesServed();
    final long fallbacks = SirixVectorizedExecutor.regionOnlyPageFallbacks();
    assertCountAgrees(where);
    assertTrue(SirixVectorizedExecutor.regionOnlyPagesServed() > served, "no page came from its columns: " + where);
    assertEquals(fallbacks, SirixVectorizedExecutor.regionOnlyPageFallbacks(), "a page fell back: " + where);
  }

  /** No number satisfies any branch, so no record has to be read to know it. */
  @ParameterizedTest
  @ValueSource(strings = {"1,2,3", "1.5,2.5,3.25", "1.5e0,2.5e0,-3.5e0", "1,2.5,3"})
  void aDisjunctionOfContradictionsNeedsNoRecords(final String values) throws Exception {
    anOrdinaryFilterIsStillAnsweredFromTheColumns(values, "($r.x gt 5 and $r.x lt 3) or ($r.x gt 9.5 and $r.x lt 7.5)");
  }

  /** A page stored in several fragments splits its values by type and counts each fragment's own. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"1,2,3,2.5e0,3.5e0 | $r.x gt 2.0e0", "1,2,3,2.5e0,3.5e0 | $r.x lt 1.5e0 or $r.x gt 2.5e0",
          "1.5e0,2.5e0,-3.5e0 | $r.x lt -1.0e0 or $r.x gt 2.0e0", "1,2,3,2.5,3.25 | $r.x lt 1.45 or $r.x gt 2.55",
          "1,2,3,2.5,3.25 | $r.x gt 1.45e0", "1,2,3,2.5,3.25 | $r.x lt 1.45e0 or $r.x gt 2.55e0"})
  void fragmentsAreStillAnsweredFromTheColumns(final String values, final String where) throws Exception {
    fixture = new QryFixture(dir, "fragments", VersioningType.INCREMENTAL, null, true);
    store(filler(values));
    fixture.update(
        "for $r in " + fixture.src(RESOURCE) + " where $r.y mod 4 = 0 return replace json value of $r.x with 2");
    final String query = "count(for $r in " + fixture.src(RESOURCE) + " where " + where + " return $r)";
    final QryFixture.Outcome expected = fixture.interpreter(query);
    Databases.clearGlobalCaches();
    final long merged = SirixVectorizedExecutor.regionMergedPages();
    assertEquals(expected, fixture.routeWithStartupSwitch(RESOURCE, -1, query, 1), query);
    assertTrue(SirixVectorizedExecutor.regionMergedPages() > merged, "no page was merged from its columns: " + where);
  }

  /** Enough values for several pages: opening the document already merges its first page. */
  private static String filler(final String values) {
    return String.join(",", Collections.nCopies(20, values));
  }

  private void assertCountAgrees(final String where) throws Exception {
    assertCountAgrees(RESOURCE, where);
  }

  private void assertCountAgrees(final String resource, final String where) throws Exception {
    final String query = "count(for $r in " + fixture.src(resource) + " where " + where + " return $r)";
    assertEquals(fixture.interpreter(query), fixture.routeWithStartupSwitch(resource, -1, query, 1), query);
  }
}
