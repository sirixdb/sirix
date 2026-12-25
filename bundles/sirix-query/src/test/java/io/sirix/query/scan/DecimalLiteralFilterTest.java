/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A comparison with an {@code xs:decimal} literal is exact for integers and decimals. No integer
 * equals a literal with a fraction, or one outside the range of a long, so {@code ne} keeps all
 * integers and {@code eq} none, however close the literal is to an integer. Decimals lie between
 * two literals that share one double, or whose doubles are neighbours.
 */
@Verifies("QRY-904")
final class DecimalLiteralFilterTest {

  private static final String RESOURCE = "r";

  /** One record of six lacks the field, so that a filter which keeps everything is also wrong. */
  private static final int REPETITIONS = 40;

  @TempDir
  Path dir;

  private QryFixture fixture;

  @BeforeEach
  void createFixture() {
    ProjectionIndexRegistry.clear();
    fixture = new QryFixture(dir, "db");
  }

  @AfterEach
  void dropFixture() {
    ProjectionIndexRegistry.clear();
    fixture.drop();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"2.5", "-34.5", "3.0", "9223372036854775808.0", "-9223372036854775809.5", "0.00000000000000000000001"})
  void integersDifferFromADecimalLiteral(final String literal) throws Exception {
    store("1", "2", "3", "-34", "9223372036854775807");
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"2.5", "3.0", "2.50", "3", "-9223372036854775808", "2.5e0"})
  void aFieldOfMixedNumbersDiffersFromALiteral(final String literal) throws Exception {
    store("1", "2.5", "3", "2.5e0", "2.51");
    assertEveryShapeAgrees(literal);
  }

  @ParameterizedTest
  @ValueSource(strings = {"2.5", "-34.5", "3.0", "9223372036854775808.0"})
  void aProjectionIndexSelectsTheSameRecords(final String literal) throws Exception {
    store("1", "2", "3", "-34", "9223372036854775000");
    final String query = "count(for $r in " + fixture.src(RESOURCE) + " where $r.x ne " + literal + " return $r)";
    final QryFixture.Outcome expected = fixture.interpreter(query);
    fixture.update("let $doc := jn:doc('" + fixture.db() + "','" + RESOURCE + "')"
        + " let $i := jn:create-projection-index($doc, '/[]', ('/[]/x', '/[]/y'), ('long', 'long'))"
        + " return sdb:commit($doc)");
    assertEquals(expected, fixture.autoWired(query), query);
  }

  /** The double nearest to each literal is an integer, the literal is not. */
  @ParameterizedTest
  @ValueSource(
      strings = {"999.99999999999999999999", "1000.00000000000000000001", "9007199254740992.5", "-9007199254740992.5"})
  void aLiteralCloseToAnIntegerEqualsNone(final String literal) throws Exception {
    store("2", "999", "1000", "1001", "9007199254740992", "-9007199254740992");
    assertEveryShapeAgrees(literal);
  }

  /** A caller of the executor may pass the decimal form of an integer. */
  @ParameterizedTest
  @CsvSource({"3.0, 160", "9223372036854775807.0, 160", "7.0, 200"})
  void aPredicateHoldsTheDecimalFormOfAnInteger(final BigDecimal literal, final long expected) throws Exception {
    store("1", "2", "3", "-34", "9223372036854775807");
    assertEquals(QryFixture.Outcome.integer(expected), fixture.aggregateWithColumns(RESOURCE, -1,
        new PredicateNode.DecCmp("x", "ne", literal), "count", "x", 1, true));
  }

  /** No integer and no double lies between the literals, but a stored decimal does. */
  @ParameterizedTest
  @CsvSource({"9007199254740992.1, 9007199254740992.3", "4503599627370496.5, 4503599627370497",
      "9007199254740992, 9007199254740992.5", "4503599627370495, 4503599627370495.5"})
  void aDecimalLiesBetweenTheLiterals(final String low, final String high) throws Exception {
    store("9007199254740992.2", "4503599627370496.7", "4503599627370495.2", "9007199254740992", "4503599627370497",
        "2");
    final String between = "$r.x gt " + low + " and $r.x lt " + high;
    assertAgrees(between, "(" + between + ") or ($r.x gt 5 and $r.x lt 4)", "(" + between + ") or $r.x eq 2",
        "(" + between + ") or $r.x gt 9007199254740992.15", between + " and $r.y ge 0", "not(" + between + ")");
  }

  /** Each comparison of a tree has its own literal, over one field and over several. */
  @ParameterizedTest
  @CsvSource({"'', 60", "e0, 60", "'', 400", "e0, 400"})
  void aTreeComparesEachLeafWithItsOwnLiteral(final String type, final int records) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? ""
          : ",")
          .append("{\"x\":")
          .append(i % 20)
          .append(".25")
          .append(type)
          .append(",\"y\":")
          .append(i % 7)
          .append(".5")
          .append(type)
          .append(",\"z\":")
          .append(i)
          .append('}');
    }
    fixture.store(RESOURCE, json.append(']').toString());
    final String low = "$r.x lt 3.25" + type;
    final String high = "$r.x ge 17.25" + type;
    final String other = "$r.y gt 4.5" + type;
    assertAgrees(low + " or " + high, high + " or " + low, low + " or " + other, other + " or " + high,
        "not(" + low + ") and (" + high + " or " + other + ")", "not(" + other + " or " + low + ")",
        low + " and " + other, other + " and " + high,
        other + " and $r.x ge 3.25" + type + " and $r.x lt 17.25" + type);
  }

  /** Nothing lies between bounds that contradict each other. */
  @ParameterizedTest
  @CsvSource({"5, 4", "5, 5", "2.5, 2.5", "2.5e0, 2.5e0", "2.5, 2.5e0"})
  void contradictingBoundsSelectNothing(final String low, final String high) throws Exception {
    store("4", "5", "2.5", "2.5e0", "4.5");
    final String nothing = "$r.x gt " + low + " and $r.x lt " + high;
    assertAgrees(nothing, "(" + nothing + ") or ($r.x gt 7 and $r.x lt 6)", "(" + nothing + ") or $r.x eq 4");
  }

  private void assertEveryShapeAgrees(final String literal) throws Exception {
    assertAgrees("$r.x ne " + literal, "$r.x != " + literal, "$r.x ne " + literal + " and $r.y ge 0",
        "$r.x ne " + literal + " and $r.x lt 3", "$r.x ne " + literal + " or $r.y lt 0", "not($r.x eq " + literal + ")",
        "$r.x eq " + literal, "$r.x eq " + literal + " or $r.x eq 2", "$r.x eq " + literal + " and $r.y ge 0");
  }

  private void assertAgrees(final String... filters) throws Exception {
    final StringBuilder wrong = new StringBuilder();
    for (final String where : filters) {
      final String selected = "(for $r in " + fixture.src(RESOURCE) + " where " + where;
      for (final String query : new String[] {"count" + selected + " return $r)", "sum" + selected + " return $r.x)"}) {
        final QryFixture.Outcome expected = fixture.interpreter(query);
        for (final QryFixture.Outcome actual : new QryFixture.Outcome[] {
            fixture.routeWithStartupSwitch(RESOURCE, -1, query, 1), fixture.autoWired(query)}) {
          if (!expected.equals(actual)) {
            wrong.append('\n')
                 .append(query)
                 .append(": interpreter ")
                 .append(expected)
                 .append(", executor ")
                 .append(actual);
          }
        }
      }
    }
    assertEquals("", wrong.toString());
  }

  private void store(final String... values) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int repetition = 0; repetition < REPETITIONS; repetition++) {
      json.append(repetition == 0
          ? ""
          : ",").append("{\"y\":").append(repetition).append('}');
      for (final String value : values) {
        json.append(",{\"x\":").append(value).append(",\"y\":").append(repetition).append('}');
      }
    }
    fixture.store(RESOURCE, json.append(']').toString());
  }
}
