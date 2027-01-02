/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The table of QRY-208, one cell at a time, and the ways of answering in which a value that is not
 * of the literal's type could go unnoticed. The expected answers are written down; the interpreter
 * has to give them as well.
 */
@Verifies("QRY-208")
final class WhereConditionTest {

  private static final String RES = "where.jn";

  /** Enough records for several pages. */
  private static final int MANY = 1_500;

  private QryFixture fixture;

  @AfterEach
  void drop() {
    if (fixture != null) {
      fixture.drop();
    }
  }

  private void store(final String json) throws Exception {
    store(json, VersioningType.SLIDING_SNAPSHOT, false);
  }

  private void store(final String json, final VersioningType versioning, final boolean statistics) throws Exception {
    fixture = new QryFixture(Files.createTempDirectory("sirix-qry-where-"), "qry-where-db", versioning, null, true,
        statistics);
    fixture.store(RES, json);
  }

  private void assertAnswer(final String expected, final String query) throws Exception {
    final String text = query.replace(QryFixture.SRC, fixture.src(RES));
    final List<String> rows = expected.isEmpty()
        ? List.of()
        : List.of(expected.split(" (?!err:)"));
    assertEquals(rows, QryRows.interpreter(fixture, text), () -> "interpreter: " + text);
    assertEquals(rows, QryRows.wired(fixture, text), () -> "vectorized: " + text);
  }

  private void assertCount(final String expected, final String condition) throws Exception {
    assertAnswer(expected, "count(for $r in SRC where " + condition + " return $r)");
  }

  private static String records(final String... values) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < values.length; i++) {
      json.append(i == 0
          ? "{"
          : ",{");
      if (!values[i].isEmpty()) {
        json.append("\"v\":").append(values[i]).append(',');
      }
      json.append("\"n\":").append(i + 1).append('}');
    }
    return json.append(']').toString();
  }

  /** The seven differences this requirement came from. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"',
      value = {"1,2,0          | $r.v          | 2", "1,2,0          | not($r.v)     | 1",
          "[1]            | $r.v          | error err:FOTY0012", "\"'a','b'\"    | $r.v gt 3     | error err:XPTY0004",
          "1,2.5,3        | $r.v ne 1     | 2", "1,'x',null     | $r.v eq 'x'   | error err:XPTY0004",
          "1,'x',null     | $r.v ne 1     | error err:XPTY0004"})
  void theDifferencesAreGone(final String values, final String condition, final String expected) throws Exception {
    store(records(values.replace('\'', '"').split(",")));

    assertCount(expected, condition);
  }

  /** One value per row of the table, one condition per column. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '"', nullValues = "-",
      value = {"-          | $r.v eq 1 | 0", "-          | $r.v ne 1 | 0", "-          | $r.v lt 1 | 0",
          "-          | $r.v ne 'x' | 0", "-          | $r.v | 0", "-          | contains($r.v, 'x') | 0",
          "null       | $r.v eq 1 | 0", "null       | $r.v ne 1 | 1", "null       | $r.v lt 1 | 1",
          "null       | $r.v le 1 | 1", "null       | $r.v gt 1 | 0", "null       | $r.v ge 1 | 0",
          "null       | $r.v eq 'x' | 0", "null       | $r.v ne 'x' | 1", "null       | $r.v lt 'x' | 1",
          "null       | $r.v le 'x' | 1", "null       | $r.v gt 'x' | 0", "null       | $r.v ge 'x' | 0",
          "null       | $r.v | 0", "null       | contains($r.v, 'x') | error err:XPTY0004",
          "true       | $r.v eq 1 | error err:XPTY0004", "false      | $r.v ne 1 | error err:XPTY0004",
          "true       | $r.v eq 'x' | error err:XPTY0004", "true       | $r.v ne 'x' | error err:XPTY0004",
          "true       | $r.v | 1", "false      | $r.v | 0", "true       | contains($r.v, 'x') | error err:XPTY0004",
          "7          | $r.v eq 'x' | error err:XPTY0004", "7          | $r.v ne 'x' | error err:XPTY0004",
          "2.5        | $r.v lt 'x' | error err:XPTY0004", "7          | $r.v | 1", "0          | $r.v | 0",
          "0.0        | $r.v | 0", "0.25       | $r.v | 1", "-0.25      | not($r.v) | 0", "1e-3       | $r.v | 1",
          "4294967296.5 | $r.v | 1", "7          | contains($r.v, 'x') | error err:XPTY0004",
          "'x'        | $r.v ne 1 | error err:XPTY0004", "'x'        | $r.v lt 1 | error err:XPTY0004",
          "'x'        | $r.v ge 1 | error err:XPTY0004", "'x'        | 1 eq $r.v | error err:XPTY0004",
          "'x'        | 1 ne $r.v | error err:XPTY0004", "'x'        | $r.v != 1 | error err:XPTY0004",
          "'x'        | $r.v | 1", "''         | $r.v | 0", "'xy'       | contains($r.v, 'x') | 1",
          "[]         | $r.v eq 1 | error err:FOTY0012", "[1]        | $r.v ne 'x' | error err:FOTY0012",
          "{}         | $r.v | error err:FOTY0012", "{}         | $r.v lt 1 | error err:FOTY0012",
          "['x']      | contains($r.v, 'x') | error err:FOTY0012", "{}         | not($r.v eq 1) | error err:FOTY0012"})
  void everyCellOfTheTable(final String value, final String condition, final String expected) throws Exception {
    store(records(value == null
        ? ""
        : value.replace('\'', '"')));

    assertCount(expected, condition);
  }

  private String many(final String usual, final String oddOne) {
    final String[] values = new String[MANY];
    for (int i = 0; i < MANY; i++) {
      values[i] = i == MANY - 7
          ? oddOne
          : usual;
    }
    return records(values);
  }

  /**
   * The page whose texts lack the literal could be left out by its summary; the last one holds
   * something else as well.
   */
  @ParameterizedTest
  @CsvSource({"3, error err:XPTY0004", "true, error err:XPTY0004", "[1], error err:FOTY0012", "{}, error err:FOTY0012",
      "null, 0"})
  void aPageIsNotLeftOutForItsTextsAlone(final String oddOne, final String expected) throws Exception {
    store(many("\"usual\"", oddOne));

    assertCount(expected, "$r.v eq 'absent'");
    assertCount(expected, "$r.v eq 'absent' and $r.n gt 0");
  }

  /**
   * The minimum and the maximum of a page could decide for all its values; one of them is no number.
   */
  @ParameterizedTest
  @CsvSource({"\"x\", error err:XPTY0004", "false, error err:XPTY0004", "[1], error err:FOTY0012", "null, 0"})
  void aPageIsNotDecidedByItsBoundsAlone(final String oddOne, final String expected) throws Exception {
    store(many("5", oddOne));

    assertCount(expected, "$r.v gt 100");
    assertAnswer(expected.equals("0")
        ? "" + (MANY - 1)
        : expected, "count(for $r in SRC where $r.v ge 5 return $r)");
  }

  /** Records without the scanned field are not visited, but the interpreter evaluates there too. */
  @Test
  void aRecordWithoutTheScannedFieldKeepsItsError() throws Exception {
    store("[{\"b\":\"text\"},{\"a\":1,\"b\":2}]");

    assertCount("error err:XPTY0004", "$r.b gt 1 and $r.a eq 1");
    assertCount("1", "$r.a eq 1 and $r.b gt 1");
    assertAnswer("error err:XPTY0004", "sum(for $r in SRC where $r.b gt 1 and $r.a eq 1 return $r.a)");
    assertAnswer("error err:XPTY0004", "for $r in SRC where $r.b gt 1 and $r.a eq 1 let $k := $r.a group by $k "
        + "return {\"k\": $k, \"c\": count($r)}");
  }

  /** What an earlier condition has made superfluous raises nothing, what comes first does. */
  @Test
  void theOrderOfTheConditionsDecidesWhichErrorIsRaised() throws Exception {
    store("[{\"a\":1,\"b\":\"x\"},{\"a\":2,\"b\":3}]");

    assertCount("1", "$r.a eq 2 and $r.b eq 3");
    assertCount("error err:XPTY0004", "$r.b lt 5 or $r.a eq 1");
    assertCount("2", "$r.a eq 1 or $r.b lt 5");
  }

  /** Two bounds of one field are one interval, but only if nothing stands between them. */
  @Test
  void aSecondBoundOfAFieldDoesNotHideTheErrorBetweenThem() throws Exception {
    store("[{\"a\":6,\"b\":3},{\"a\":7,\"b\":3}]");

    assertCount("error err:XPTY0004", "$r.a gt 5 and $r.b eq 'x' and $r.a lt 9");
    assertCount("error err:XPTY0004", "$r.b eq 'x' and $r.a gt 5 and $r.a lt 9");
    assertCount("error err:XPTY0004", "$r.b eq 'x' and $r.b eq 'y'");
  }

  /** A condition that can hold without any of its fields. */
  @Test
  void aNegatedConjunctionOfNegationsIsAnswered() throws Exception {
    store("[{\"a\":1},{\"b\":1},{\"n\":1},{\"a\":2,\"b\":1}]");

    assertCount("3", "not((not($r.a eq 1) and not($r.b eq 1)))");
  }

  private void index(final String type) throws Exception {
    final String source = fixture.src(RES);
    final String document = source.substring(0, source.length() - 2);
    QryRows.update(fixture, "let $doc := " + document + " let $made := jn:create-projection-index($doc, '/[]', "
        + "('/[]/n','/[]/v'), ('long','" + type + "')) return sdb:commit($doc)");
  }

  /** The index has nothing in a row whose member is an array, and does not say so. */
  @ParameterizedTest
  @CsvSource({"[1], error err:FOTY0012", "\"x\", error err:XPTY0004", "{}, error err:FOTY0012", "null, 3", "2.5, 3"})
  void aProjectionIndexDoesNotHideAnotherType(final String oddOne, final String expected) throws Exception {
    store(records("5", "0", "7", oddOne, "9"));
    index("long");

    assertCount(expected, "$r.v ge 5");
    assertAnswer(expected.startsWith("error")
        ? expected
        : "9", "sum(for $r in SRC where $r.v ge 5 return $r.n)");
    assertAnswer(expected.startsWith("error")
        ? expected
        : "1 3 5", "for $r in SRC where $r.v ge 5 return $r.n");
  }

  @Test
  void aProjectionIndexWithoutAnyRowAnswers() throws Exception {
    store("[]");
    index("long");

    assertCount("0", "$r.v ge 5");
  }

  /** Stored counts and bounds of a path are about its numbers, whatever else it holds. */
  @Test
  void theStatisticsOfAPathDoNotHideAnotherType() throws Exception {
    store(records("5", "\"x\"", "7"), VersioningType.SLIDING_SNAPSHOT, true);

    assertCount("error err:XPTY0004", "$r.v ge 5");
    assertCount("error err:XPTY0004", "$r.v gt 100");
    assertCount("3", "$r.v");
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("QRY-209")
  void theNextRevisionIsScannedByItsOwnPages(final VersioningType versioning) throws Exception {
    final StringBuilder json = new StringBuilder("[{\"d\":\"x\",\"n\":0}");
    for (int i = 1; i < MANY; i++) {
      json.append(",{\"n\":").append(i).append('}');
    }
    store(json.append(']').toString(), versioning, false);
    final String count = "count(for $r in SRC where $r.d eq 'x' return $r)";
    final String sum = "sum(for $r in SRC where $r.d ne 'y' return $r.n)";
    final String groups = "for $r in SRC where $r.d ge 'x' let $k := $r.d group by $k return count($r)";
    final String document = fixture.src(RES).substring(0, fixture.src(RES).length() - 2);
    final String append = "append json {\"d\":\"x\",\"n\":900} into " + document;
    final List<String> queries = new ArrayList<>();
    for (final String query : new String[] {count, sum, groups}) {
      queries.add(query.replace(QryFixture.SRC, fixture.srcAt(RES, 1)));
    }
    queries.add(append);
    for (final int revision : new int[] {2, 1}) {
      for (final String query : new String[] {count, sum, groups}) {
        queries.add(query.replace(QryFixture.SRC, fixture.srcAt(RES, revision)));
      }
    }

    final List<List<String>> answers = QryRows.wiredOnOneStore(fixture, queries);

    final List<List<String>> before = List.of(List.of("1"), List.of("0"), List.of("1"));
    assertEquals(before, answers.subList(0, 3), "revision 1");
    assertEquals(List.of(List.of("2"), List.of("900"), List.of("2")), answers.subList(4, 7), "revision 2");
    assertEquals(before, answers.subList(7, 10), "revision 1 again");
  }

  @ParameterizedTest
  @EnumSource
  @Verifies("QRY-209")
  @DisplayName("a page that no record can match by its numbers still has the field for the next query")
  void aPageWithoutAMatchIsNotLeftOutLater(final VersioningType versioning) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < MANY; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"n\":").append(i).append(",\"t\":\"x\"}");
    }
    store(json.append(']').toString(), versioning, false);
    final List<String> queries = List.of("count(for $r in SRC where $r.n lt 5 and contains($r.t, 'x') return $r)",
        "count(for $r in SRC where $r.n ge 5 return $r)", "sum(for $r in SRC where $r.n ge 0 return $r.n)");

    final List<List<String>> answers = QryRows.wiredOnOneStore(fixture,
        queries.stream().map(query -> query.replace(QryFixture.SRC, fixture.srcAt(RES, 1))).toList());

    assertEquals(
        List.of(List.of("5"), List.of(String.valueOf(MANY - 5)), List.of(String.valueOf((long) MANY * (MANY - 1) / 2))),
        answers);
  }

  /** The scan of the first query ends at its first page; the second one needs the others too. */
  @Test
  @Verifies("QRY-209")
  void aScanThatStoppedEarlyLeavesNothingBehind() throws Exception {
    store(many("\"x\"", "\"y\""), VersioningType.SLIDING_SNAPSHOT, false);
    final String all = fixture.src(RES);

    assertEquals(
        List.of(List.of("error err:XPTY0004"), List.of(Integer.toString(MANY * (MANY + 1) / 2)),
            List.of(Integer.toString(MANY))),
        QryRows.wiredOnOneStore(fixture,
            List.of("sum(for $r in " + all + " where $r.v gt 1 return $r.n)",
                "sum(for $r in " + all + " where $r.v ne 'z' return $r.n)",
                "count(for $r in " + all + " where $r.v ne 'z' return $r)")));
  }

  /** An open write transaction has values that no revision has, and pages that still change. */
  @Test
  @Verifies("QRY-209")
  void anOpenTransactionIsAnsweredFromAnIndexWithoutArraysOnly() throws Exception {
    store(records("5", "0", "7"));
    index("long");
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      final PredicateNode atLeastFive = new PredicateNode.NumCmp("v", "ge", 5L);
      final String[] source = {"[]"};
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(wtx, 1);
      try {
        append(wtx, "{\"v\":9,\"n\":20}");
        assertEquals(List.of("21"), QryRows.texts(executor.executeAggregate(ctx, source, "sum", "v")));
        assertNull(executor.executePredicateAggregate(ctx, source, atLeastFive, "sum", "n"));
        assertNull(executor.executePredicateCount(ctx, source, atLeastFive));

        append(wtx, "{\"v\":[9],\"n\":20}");
        assertThrows(VectorizedRouteRefusedException.class, () -> executor.executeAggregate(ctx, source, "sum", "v"),
            "the interpreter raises an error for the array");
      } finally {
        executor.close();
        wtx.rollback();
      }
    }
  }

  private static void append(final JsonNodeTrx wtx, final String record) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
  }
}
