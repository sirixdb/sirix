/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.page.ForcedForms;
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
 * QRY-208 on random documents and random conditions: whatever the compared fields hold, a query
 * behind a {@code where} gives the answer of the interpreter, or its error code, in every revision.
 */
final class WhereConditionPropertyTest {

  private static final String RES = "conditions.jn";
  private static final List<String> FIELDS = List.of("a", "b", "c", "d");

  private static final List<String> RESULTS = List.of("count(for $r in SRC where COND return $r)",
      "count(for $r in SRC where COND return $r)", "count(for $r in SRC where COND return $r)",
      "count(for $r in SRC where COND return $r.a)", "sum(for $r in SRC where COND return $r.n)",
      "min(for $r in SRC where COND return $r.n)", "max(for $r in SRC where COND return $r.b)",
      "avg(for $r in SRC where COND return $r.n)", "for $r in SRC where COND return $r.id",
      "for $r in SRC where COND let $k := $r.k group by $k return {\"k\": $k, \"count\": count($r)}",
      "for $r in SRC where COND let $k := $r.a group by $k return {\"k\": $k, \"count\": count($r)}",
      "for $r in SRC where COND let $k := $r.k, $b := $r.b group by $k, $b "
          + "return {\"k\": $k, \"b\": $b, \"count\": count($r)}",
      "for $r in SRC where COND let $k := $r.k group by $k return {\"k\": $k, \"s\": sum($r.n)}",
      "for $r in SRC where COND order by $r.id return {\"id\": $r.id, \"n\": $r.n}");

  /** Values of one member; an absent member is the empty text. */
  private static final List<String> INTEGERS = List.of("0", "1", "2", "5", "-1", "7");
  private static final List<String> NUMBERS = List.of("0", "1", "2.5", "1.0", "-1", "7", "1e2", "0.0", "0.5", "-0.25");
  private static final List<String> TEXTS = List.of("\"x\"", "\"y\"", "\"xy\"", "\"\"", "\"5\"");
  private static final List<String> FLAGS = List.of("true", "false");
  private static final List<String> ANYTHING =
      List.of("null", "null", "\"x\"", "1", "2.5", "true", "[]", "[1]", "{}", "{\"a\":1}");

  /** Which form the pages of the records are stored in; a scan reads each in its own way. */
  enum Forms {
    SLOTTED, ROWS, MIXED;

    ForcedForms force() {
      return switch (this) {
        case SLOTTED -> ForcedForms.slotted();
        case ROWS -> ForcedForms.rows();
        case MIXED -> ForcedForms.on((pageKey, revision) -> (pageKey + revision & 1) == 0);
      };
    }
  }

  /** What a store has beside the records, each of which can answer a condition by itself. */
  enum Aids {
    NONE, STATISTICS, PROJECTION
  }

  /**
   * What one member of the records holds: a type, how often it is missing, null, or something else.
   */
  record Column(List<String> plain, int missing, int nulls, int odd) {

    String value(final int choice, final int other) {
      final int at = choice % 100;
      if (at < missing) {
        return "";
      }
      if (at < missing + nulls) {
        return "null";
      }
      return at < missing + nulls + odd
          ? ANYTHING.get(other % ANYTHING.size())
          : plain.get(other % plain.size());
    }
  }

  @Provide
  Arbitrary<List<Column>> columns() {
    final Arbitrary<List<String>> types = Arbitraries.of(INTEGERS, INTEGERS, NUMBERS, TEXTS, TEXTS, FLAGS);
    return Combinators.combine(types, Arbitraries.of(0, 0, 10, 60), Arbitraries.of(0, 0, 0, 15),
        Arbitraries.of(0, 0, 0, 0, 1, 20)).as(Column::new).list().ofSize(FIELDS.size());
  }

  @Provide
  Arbitrary<List<Integer>> records() {
    final Arbitrary<Integer> choice = Arbitraries.integers().between(0, 999_999).withoutEdgeCases();
    return Arbitraries.frequencyOf(Tuple.of(6, choice.list().ofMaxSize(12)),
        Tuple.of(3, choice.list().ofMinSize(400).ofMaxSize(900)));
  }

  private static String record(final int id, final int seed, final List<Column> columns) {
    final StringBuilder json = new StringBuilder("{\"id\":").append(id);
    int random = seed;
    for (int f = 0; f < FIELDS.size(); f++) {
      random = random * 1_103_515_245 + 12_345;
      final int choice = random >>> 8 & 0xFFFF;
      random = random * 1_103_515_245 + 12_345;
      final String value = columns.get(f).value(choice, random >>> 8 & 0xFFFF);
      if (!value.isEmpty()) {
        json.append(",\"").append(FIELDS.get(f)).append("\":").append(value);
      }
    }
    return json.append(",\"n\":").append(id % 13).append(",\"k\":\"k").append(id % 3).append("\"}").toString();
  }

  private static Arbitrary<String> leaves() {
    final Arbitrary<String> field = Arbitraries.of(FIELDS).map(name -> "$r." + name);
    final Arbitrary<String> operator =
        Arbitraries.of("eq", "ne", "lt", "le", "gt", "ge", "eq", "ne", "=", "!=", "<", "<=", ">", ">=");
    final Arbitrary<String> literal =
        Arbitraries.of("0", "1", "2", "5", "2.5", "1.0", "0.5", "-1", "1e0", "'x'", "'x'", "'y'", "''", "'5'");
    final Arbitrary<String> compared =
        Combinators.combine(field, operator, literal, Arbitraries.integers().between(0, 7))
                   .as((f, op, value, side) -> side == 0
                       ? value + " " + op + " " + f
                       : f + " " + op + " " + value);
    return Arbitraries.frequencyOf(Tuple.of(6, compared), Tuple.of(1, field),
        Tuple.of(1, field.map(f -> "contains(" + f + ", 'x')")));
  }

  /** Every other condition compares only two of the fields, so that one of them often comes twice. */
  @Provide
  Arbitrary<List<String>> conditions() {
    return Combinators.combine(anyCondition(), Arbitraries.of(false, true))
                      .as((text, narrow) -> narrow
                          ? text.replace("$r.c", "$r.a").replace("$r.d", "$r.b")
                          : text)
                      .list()
                      .ofSize(8);
  }

  private static Arbitrary<String> anyCondition() {
    return Arbitraries.lazyOf(WhereConditionPropertyTest::leaves, WhereConditionPropertyTest::leaves,
        () -> condition(0).map(inner -> "not(" + inner + ")"), () -> joined(" and "), () -> joined(" and "),
        () -> joined(" or "));
  }

  private static Arbitrary<String> condition(final int depth) {
    if (depth >= 2) {
      return leaves();
    }
    return Arbitraries.frequencyOf(Tuple.of(4, leaves()),
        Tuple.of(1, Arbitraries.lazy(() -> condition(depth + 1)).map(inner -> "not(" + inner + ")")),
        Tuple.of(1, Arbitraries.lazy(() -> joined(" and ", depth + 1))),
        Tuple.of(1, Arbitraries.lazy(() -> joined(" or ", depth + 1))));
  }

  private static Arbitrary<String> joined(final String operator) {
    return joined(operator, 0);
  }

  private static Arbitrary<String> joined(final String operator, final int depth) {
    return condition(depth).list().ofMinSize(2).ofMaxSize(3).map(parts -> "(" + String.join(operator, parts) + ")");
  }

  /** A projection index with one column for each field, of the type most of its values have. */
  private static String projection(final String document, final List<Column> columns) {
    final StringBuilder paths = new StringBuilder("'/[]/n'");
    final StringBuilder types = new StringBuilder("'long'");
    for (int f = 0; f < FIELDS.size(); f++) {
      final List<String> plain = columns.get(f).plain();
      paths.append(",'/[]/").append(FIELDS.get(f)).append('\'');
      types.append(plain == INTEGERS
          ? ",'long'"
          : plain == NUMBERS
              ? ",'decimal'"
              : plain == FLAGS
                  ? ",'boolean'"
                  : ",'string'");
    }
    return "let $doc := " + document + " let $made := jn:create-projection-index($doc, '/[]', (" + paths + "), ("
        + types + ")) return sdb:commit($doc)";
  }

  private static String query(final String result, final String condition, final String source) {
    return result.replace(QryFixture.SRC, source).replace("COND", condition);
  }

  @Property(tries = 60, shrinking = ShrinkingMode.BOUNDED)
  @Verifies("QRY-208")
  @Label("a query behind a where clause answers what the interpreter answers, or raises its error")
  void everyConditionDecidesLikeTheInterpreter(@ForAll("columns") final List<Column> columns,
      @ForAll("records") final List<Integer> seeds, @ForAll("conditions") final List<String> conditions,
      @ForAll("results") final List<String> results, @ForAll final VersioningType versioning, @ForAll final Aids aids,
      @ForAll final Forms forms) throws Exception {
    final QryFixture fixture = new QryFixture(Files.createTempDirectory("sirix-qry-where-"), "qry-where", versioning,
        null, true, aids == Aids.STATISTICS);
    try (final ForcedForms _ = forms.force()) {
      final List<String> records = new ArrayList<>(seeds.size());
      for (int i = 0; i < seeds.size(); i++) {
        records.add(record(i, seeds.get(i), columns));
      }
      fixture.store(RES, "[" + String.join(",", records) + "]");
      final String source = fixture.src(RES);
      final String document = source.substring(0, source.length() - 2);
      if (aids == Aids.PROJECTION) {
        QryRows.update(fixture, projection(document, columns));
      }
      final int before = fixture.mostRecentRevision(RES);
      // One further revision, so that pages are put together from two of them, and what the scans of the
      // first one have found is at hand when the second one is scanned.
      final List<String> queries = new ArrayList<>();
      for (int i = 0; i < conditions.size(); i++) {
        queries.add(query(results.get(i), conditions.get(i), fixture.srcAt(RES, before)));
      }
      queries.add("append json " + record(seeds.size(), seeds.size() * 7 + 3, columns) + " into " + document);
      for (int i = 0; i < conditions.size(); i++) {
        queries.add(query(results.get(i), conditions.get(i), fixture.srcAt(RES, before + 1)));
      }
      final List<List<String>> answers = QryRows.wiredOnOneStore(fixture, queries);
      for (int i = 0; i < queries.size(); i++) {
        if (i != conditions.size()) {
          final String text = queries.get(i);
          assertEquals(QryRows.interpreter(fixture, text), answers.get(i), () -> versioning + " " + aids + " " + forms + ": " + text);
        }
      }
    } finally {
      fixture.drop();
    }
  }

  @Provide
  Arbitrary<List<String>> results() {
    return Arbitraries.of(RESULTS).list().ofSize(8);
  }
}
