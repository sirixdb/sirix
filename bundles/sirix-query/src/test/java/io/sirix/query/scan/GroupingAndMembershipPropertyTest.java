/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.Tuple;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-206 and QRY-207 on random documents: whatever the records hold and in whichever revision, a
 * grouping and a query behind a membership test answer what the interpreter answers, an error
 * included.
 */
final class GroupingAndMembershipPropertyTest {

  private static final String RES = "random.jn";
  private static final String MEMBER = "where some $g in $r.tags[] satisfies $g eq 'x' ";

  private static final List<String> QUERIES = List.of("sum(for $r in SRC " + MEMBER + "return $r.n)",
      "avg(for $r in SRC " + MEMBER + "return $r.n)", "min(for $r in SRC " + MEMBER + "return $r.n)",
      "max(for $r in SRC " + MEMBER + "return $r.n)", "count(for $r in SRC " + MEMBER + "return $r)",
      "count(for $r in SRC " + MEMBER + "return $r.n)",
      "sum(for $r in SRC where $r.id gt 3 and (some $g in $r.tags[] satisfies $g eq 'x') return $r.n)",
      "count(for $r in SRC where not(some $g in $r.tags[] satisfies $g eq 'x') return $r)",
      "for $r in SRC " + MEMBER + "let $c := $r.c group by $c return {\"c\": $c, \"count\": count($r)}",
      "for $r in SRC " + MEMBER + "let $n := $r.n group by $n return {\"n\": $n, \"count\": count($r)}",
      "for $r in SRC " + MEMBER + "let $c := $r.c, $n := $r.n group by $c, $n "
          + "return {\"c\": $c, \"n\": $n, \"count\": count($r)}",
      "for $r in SRC " + MEMBER + "let $c := $r.c group by $c return {\"c\": $c, \"s\": sum($r.n)}",
      "for $r in SRC let $c := $r.c group by $c return {\"c\": $c, \"count\": count($r)}",
      "for $r in SRC let $c := $r.c, $n := $r.n group by $c, $n return {\"c\": $c, \"n\": $n, \"count\": count($r)}",
      "count(for $r in SRC let $c := $r.c group by $c return $c)", "sum(for $r in SRC return $r.n)",
      "max(for $r in SRC return $r.n)");

  /** One record; an absent member is the empty text. */
  record Row(String tags, String n, String c) {

    String json(final int id) {
      return "{\"id\":" + id + member("tags", tags) + member("n", n) + member("c", c) + "}";
    }

    private static String member(final String name, final String value) {
      return value.isEmpty()
          ? ""
          : ",\"" + name + "\":" + value;
    }
  }

  /** One further revision: what it does, where, and the record it adds. */
  record Step(int kind, int at, Row row) {
  }

  /** Records whose members have the types the queries ask for, null and absence included. */
  private static Arbitrary<Row> plainRows() {
    final Arbitrary<String> element = Arbitraries.of("\"x\"", "\"y\"", "\"xx\"", "\"\"", "null");
    return rows(element, Arbitraries.of("", "0", "7", "-3", "1.5", "9000000000"),
        Arbitraries.of("", "\"a\"", "\"b\"", "\"\"", "null"));
  }

  /** Records that also hold values no string comparison, sum or grouping takes. */
  private static Arbitrary<Row> oddRows() {
    final Arbitrary<String> element =
        Arbitraries.of("\"x\"", "\"x\"", "\"y\"", "null", "1", "true", "[\"x\"]", "{\"a\":\"x\"}");
    return rows(element, Arbitraries.of("", "7", "7", "8", "[2]", "\"s\"", "null"),
        Arbitraries.of("", "\"a\"", "\"a\"", "\"b\"", "3", "true", "[\"a\"]", "[]", "{\"a\":\"a\"}"));
  }

  private static Arbitrary<Row> rows(final Arbitrary<String> element, final Arbitrary<String> n,
      final Arbitrary<String> c) {
    final Arbitrary<String> tags =
        element.list().ofMaxSize(4).map(elements -> "[" + String.join(",", elements) + "]").injectNull(0.2);
    return Combinators.combine(tags, n, c)
                      .as((t, number, text) -> new Row(t == null
                          ? ""
                          : t, number, text));
  }

  @Provide
  Arbitrary<List<Row>> documents() {
    return Arbitraries.frequencyOf(Tuple.of(6, plainRows().list().ofMaxSize(40)),
        Tuple.of(3, oddRows().list().ofMaxSize(8)), Tuple.of(1, plainRows().list().ofMinSize(300).ofMaxSize(600)));
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(Arbitraries.integers().between(0, 3), Arbitraries.integers().between(0, 1_000),
        plainRows()).as(Step::new).list().ofMaxSize(3);
  }

  @Property(tries = 40, shrinking = ShrinkingMode.BOUNDED)
  @Verifies("QRY-206")
  @Verifies("QRY-207")
  @Label("groupings and membership tests answer what the interpreter answers, in every revision")
  void everyRevisionAnswersLikeTheInterpreter(@ForAll("documents") final List<Row> document,
      @ForAll("steps") final List<Step> steps, @ForAll final VersioningType versioning,
      @ForAll("queryChoice") final List<Integer> chosen) throws Exception {
    final QryFixture fixture =
        new QryFixture(Files.createTempDirectory("sirix-qry-random-"), "qry-random", versioning, null, true);
    try {
      final List<String> records = new ArrayList<>(document.size());
      for (int i = 0; i < document.size(); i++) {
        records.add(document.get(i).json(i));
      }
      fixture.store(RES, "[" + String.join(",", records) + "]");
      int size = document.size();
      for (int i = 0; i < steps.size(); i++) {
        size = apply(fixture, steps.get(i), size, 10_000 + i);
      }
      final int revisions = fixture.mostRecentRevision(RES);
      for (int revision = 1; revision <= revisions; revision++) {
        for (final int query : chosen) {
          final String text = QUERIES.get(query).replace(QryFixture.SRC, fixture.srcAt(RES, revision));
          assertEquals(QryRows.interpreter(fixture, text), QryRows.wired(fixture, text),
              () -> versioning + ": " + text);
        }
      }
    } finally {
      fixture.drop();
    }
  }

  @Provide
  Arbitrary<List<Integer>> queryChoice() {
    return Arbitraries.integers().between(0, QUERIES.size() - 1).list().uniqueElements().ofSize(6);
  }

  /** Commits one further revision and answers the number of records it holds. */
  private static int apply(final QryFixture fixture, final Step step, final int size, final int id) throws Exception {
    final String source = fixture.src(RES);
    final String document = source.substring(0, source.length() - 2);
    if (size == 0 || step.kind() == 0) {
      QryRows.update(fixture, "append json " + step.row().json(id) + " into " + document);
      return size + 1;
    }
    final int at = step.at() % size;
    switch (step.kind()) {
      case 1 -> {
        QryRows.update(fixture, "delete json " + document + "[" + at + "]");
        return size - 1;
      }
      case 2 -> QryRows.update(fixture, "for $r in " + source + " where exists($r.tags) and $r.id mod 3 eq " + at % 3
          + " return append json \"x\" into $r.tags");
      default -> QryRows.update(fixture, "for $r in " + source + " where exists($r.n) and $r.id mod 3 eq " + at % 3
          + " return replace json value of $r.n with " + at);
    }
    return size;
  }
}
