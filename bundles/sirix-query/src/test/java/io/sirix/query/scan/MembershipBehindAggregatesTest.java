/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-207: an aggregate or a grouping behind {@code some … satisfies} over an array selects the
 * records that the interpreter selects.
 */
final class MembershipBehindAggregatesTest {

  private static final String RES = "tagged.jn";

  private QryFixture fixture;

  @BeforeEach
  void create() throws Exception {
    fixture = new QryFixture(Files.createTempDirectory("sirix-qry-membership-"), "qry-membership",
        VersioningType.SLIDING_SNAPSHOT, null, true);
    final StringBuilder sb = new StringBuilder("[");
    for (int i = 0; i < 700; i++) {
      if (i > 0) {
        sb.append(',');
      }
      sb.append("{\"id\":")
        .append(i)
        .append(",\"n\":")
        .append(i % 13)
        .append(",\"city\":\"c")
        .append(i % 5)
        .append('"');
      if (i % 7 != 0) {
        sb.append(",\"tags\":[");
        if (i % 6 != 0) {
          sb.append(i % 3 == 0
              ? "\"x\""
              : "\"y\",\"x\"");
        }
        sb.append(']');
      }
      sb.append('}');
    }
    fixture.store(RES, sb.append(']').toString());
  }

  @AfterEach
  void drop() {
    fixture.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {"sum(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' return $r.n)",
      "avg(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'y' return $r.n)",
      "min(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' return $r.n)",
      "max(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'y' return $r.n)",
      "count(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' return $r.n)",
      "count(for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' return $r)",
      "sum(for $r in SRC where $r.n gt 4 and (some $g in $r.tags[] satisfies $g eq 'x') return $r.n)",
      "for $r in SRC where some $g in $r.tags[] satisfies $g eq 'y' let $c := $r.city group by $c "
          + "return {\"city\": $c, \"count\": count($r)}",
      "for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' let $n := $r.n group by $n "
          + "return {\"n\": $n, \"count\": count($r)}",
      "for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' let $c := $r.city, $n := $r.n group by $c, $n "
          + "return {\"c\": $c, \"n\": $n, \"count\": count($r)}",
      "for $r in SRC where some $g in $r.tags[] satisfies $g eq 'x' let $c := $r.city group by $c "
          + "return {\"c\": $c, \"s\": sum($r.n)}"})
  @Verifies("QRY-207")
  @DisplayName("the answer behind a membership test is the interpreter's")
  void answersBehindAMembershipTest(final String query) throws Exception {
    final String expanded = query.replace(QryFixture.SRC, fixture.src(RES));
    final List<String> expected = QryRows.interpreter(fixture, expanded);
    assertEquals(expected, QryRows.wired(fixture, expanded));
  }

  @ParameterizedTest(name = "tags {0}")
  @ValueSource(strings = {"[1,\"x\"]", "[true,\"x\"]", "[[\"x\"]]", "[{\"a\":\"x\"}]", "[\"y\",1]", "[\"x\",1]",
      "[null,\"x\"]", "[null]", "[\"y\",null,\"x\",[]]"})
  @Verifies("QRY-207")
  @DisplayName("an element that is no string decides as in the interpreter: an error before a match, nothing after it")
  void elementsThatAreNoStrings(final String tags) throws Exception {
    final String resource = "odd.jn";
    fixture.store(resource,
        "[{\"id\":0,\"n\":1,\"city\":\"a\",\"tags\":[\"x\"]},{\"id\":1,\"n\":2,\"city\":\"a\",\"tags\":" + tags + "}]");
    final String member = " where some $g in $r.tags[] satisfies $g eq 'x' ";
    final String source = fixture.src(resource);
    for (final String query : List.of("sum(for $r in " + source + member + "return $r.n)",
        "count(for $r in " + source + member + "return $r)", "count(for $r in " + source + member + "return $r.n)",
        "for $r in " + source + member + "let $c := $r.city group by $c return {\"city\": $c, \"count\": count($r)}",
        "for $r in " + source + member
            + "let $c := $r.city, $n := $r.n group by $c, $n return {\"c\": $c, \"n\": $n, \"count\": count($r)}")) {
      assertEquals(QryRows.interpreter(fixture, query), QryRows.wired(fixture, query), query);
    }
  }

  @Test
  @Verifies("QRY-207")
  @DisplayName("an element behind a match says nothing about the next record")
  void aRecordIsDecidedByItsOwnElements() throws Exception {
    fixture.store("behind.jn", "[{\"n\":1,\"city\":\"a\",\"tags\":[\"x\",1]},{\"n\":2,\"city\":\"b\",\"tags\":[\"y\"]},"
        + "{\"n\":3,\"city\":\"a\",\"tags\":[\"x\"]}]");
    final PredicateNode member = new PredicateNode.ArrayContains("tags", "x");
    try (BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session =
            store.lookup(fixture.db()).getDatabase().beginResourceSession("behind.jn")) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
      try {
        final String[] records = {"[]"};
        assertEquals(List.of("{\"city\":\"a\",\"count\":2}"),
            QryRows.texts(executor.executePredicateGroupByCount(null, records, member, "city")));
        assertEquals(List.of("4"),
            QryRows.texts(executor.executePredicateAggregate(null, records, member, "sum", "n")));
        assertEquals(List.of("2"), QryRows.texts(executor.executePredicateCount(null, records, member)));
      } finally {
        executor.close();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"[\"a\"]", "[]", "{\"k\":\"a\"}", "[2]"})
  @Verifies("QRY-206")
  @DisplayName("an array or an object is no grouping key and no number, whatever its first element is")
  void complexValuesAreNotTheirFirstElement(final String value) throws Exception {
    final String resource = "complex.jn";
    fixture.store(resource,
        "[{\"t\":\"a\",\"n\":1,\"tags\":[\"x\"]},{\"t\":" + value + ",\"n\":" + value + ",\"tags\":[\"x\"]}]");
    final String source = fixture.src(resource);
    final String member = " where some $g in $r.tags[] satisfies $g eq 'x'";
    for (final String query : List.of(
        "for $r in " + source + " let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "for $r in " + source + member + " let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "count(for $r in " + source + " let $t := $r.t group by $t return $t)",
        "count(distinct-values(for $r in " + source + " return $r.t))", "sum(for $r in " + source + " return $r.n)",
        "sum(for $r in " + source + member + " return $r.n)")) {
      final List<String> expected = QryRows.interpreter(fixture, query);
      assertEquals(QryRows.ERROR, expected.getFirst().substring(0, QryRows.ERROR.length()), query);
      assertEquals(expected, QryRows.wired(fixture, query), query);
    }

    // No record has both fields, so the second field is found by a pass of its own.
    fixture.store("sparse.jn", "[{\"c\":\"a\"},{\"t\":" + value + "}]");
    final String sparse = "for $r in " + fixture.src("sparse.jn")
        + " let $c := $r.c, $t := $r.t group by $c, $t return {\"c\": $c, \"t\": $t, \"count\": count($r)}";
    final List<String> expected = QryRows.interpreter(fixture, sparse);
    assertEquals(QryRows.ERROR, expected.getFirst().substring(0, QryRows.ERROR.length()), sparse);
    assertEquals(expected, QryRows.wired(fixture, sparse), sparse);
  }
}
