/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-206: a grouping answers for any number of distinct values, with the rows of the interpreter.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class GroupByManyValuesTest {

  private static final String RES = "many.jn";

  private Path dir;
  private QryFixture fixture;

  @BeforeEach
  void create() throws Exception {
    dir = Files.createTempDirectory("sirix-qry-many-values-");
    fixture = new QryFixture(dir, "qry-many-values", VersioningType.SLIDING_SNAPSHOT, null, true);
  }

  @AfterEach
  void drop() {
    fixture.drop();
  }

  private static String records(final int records, final int distinct, final String prefix) {
    final StringBuilder sb = new StringBuilder(records * (prefix.length() + 32));
    sb.append('[');
    for (int i = 0; i < records; i++) {
      if (i > 0) {
        sb.append(',');
      }
      sb.append("{\"id\":").append(i).append(",\"t\":\"").append(prefix).append(i % distinct).append("\"}");
    }
    return sb.append(']').toString();
  }

  private String countByText() {
    return "for $r in " + fixture.src(RES) + " let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}";
  }

  @ParameterizedTest(name = "{0} distinct values")
  @ValueSource(ints = {4_095, 4_096, 4_097, 9_000})
  @Verifies("QRY-206")
  @DisplayName("counting by a text field ends for any number of distinct values")
  void countsByTextWithManyValues(final int distinct) throws Exception {
    fixture.store(RES, records(distinct + 500, distinct, "v"));
    final List<String> rows = QryRows.wired(fixture, countByText());
    assertEquals(distinct, rows.size());
    assertEquals(QryRows.interpreter(fixture, countByText()), rows);
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("values that differ only behind a long common beginning are told apart")
  void countsByTextWithACommonBeginning() throws Exception {
    fixture.store(RES, records(6_000, 5_000, "https://example.org/a/common/beginning/"));
    assertEquals(QryRows.interpreter(fixture, countByText()), QryRows.wired(fixture, countByText()));
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("compressed texts are grouped by the text, not by its stored form")
  void countsByCompressedText() throws Exception {
    fixture.store("any.jn", "[]");
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(dir.resolve(fixture.db()))) {
      database.createResource(ResourceConfiguration.newBuilder(RES)
                                                   .buildPathSummary(true)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RES); JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader(records(3_000, 9, "a compressible text of several words, number ")));
        trx.commit();
      }
    }
    assertEquals(QryRows.interpreter(fixture, countByText()), QryRows.wired(fixture, countByText()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "true", "null", "1.5", "\"1\"", "\"\"", "1,\"in\":{\"t\":\"1\"}",
      "\"1\",\"in\":{\"t\":1}", "true,\"in\":{\"t\":\"true\"}"})
  @Verifies("QRY-206")
  @DisplayName("a value of another type is no text, with a path summary and without one")
  void valuesOfOtherTypesAreNoTexts(final String value) throws Exception {
    for (final boolean summary : new boolean[] {true, false}) {
      final Path place = dir.resolve("types-" + summary);
      final QryFixture types = new QryFixture(place, "qry-types", VersioningType.SLIDING_SNAPSHOT, null, summary);
      try {
        final String odd = "{\"t\":" + value + "}";
        int number = 0;
        // The kind of the first value chooses the way through the pages, so each order is one of its own.
        for (final String records : List.of(odd + "," + odd, odd + ",{\"t\":\"a\"}", "{\"t\":\"a\"}," + odd,
            "{\"t\":\"1\"}," + odd, "{\"t\":\"a\"}," + odd + ",{\"t\":\"1\"}")) {
          final String resource = "types-" + number++ + ".jn";
          types.store(resource, "[" + records + "]");
          for (final String query : List.of(
              "for $r in SRC let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
              "count(distinct-values(for $r in SRC return $r.t))")) {
            final String asked = query.replace(QryFixture.SRC, types.src(resource));
            assertEquals(QryRows.interpreter(types, asked), QryRows.wired(types, asked), records + " " + summary);
          }
        }
      } finally {
        types.drop();
      }
    }
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("a projection index answers for many distinct values")
  void countsOverAProjectionWithManyValues() throws Exception {
    fixture.store(RES, records(9_500, 9_000, "a common beginning "));
    final String src = fixture.src(RES);
    QryRows.update(fixture,
        "let $d := " + src.substring(0, src.length() - "[]".length())
            + " let $stats := jn:create-projection-index($d, '/[]', ('/[]/id', '/[]/t'), ('long', 'string'))"
            + " return {\"revision\": sdb:commit($d)}");
    for (final String query : List.of(countByText(), "count(distinct-values(for $r in " + src + " return $r.t))",
        "for $r in " + src + " where $r.id ge 100 let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "for $r in " + src + " let $t := $r.t group by $t return {\"t\": $t, \"sum\": sum($r.id)}")) {
      assertEquals(QryRows.interpreter(fixture, query), QryRows.wired(fixture, query), query);
    }
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("the neighbouring routes answer for many distinct values: distinct counts, joins, several fields")
  void neighbouringRoutesWithManyValues() throws Exception {
    fixture.store(RES, records(9_500, 9_000, "v"));
    final String src = fixture.src(RES);
    for (final String query : List.of("count(for $r in " + src + " let $t := $r.t group by $t return $t)",
        "count(distinct-values(for $r in " + src + " return $r.t))",
        "for $r in " + src + " let $t := $r.t, $i := $r.id group by $t, $i return {\"t\": $t, \"i\": $i, "
            + "\"count\": count($r)}",
        "for $r in " + src + " let $i := $r.id group by $i return {\"i\": $i, \"count\": count($r)}",
        "for $r in " + src + " where $r.id ge 0 let $t := $r.t group by $t return {\"t\": $t, \"count\": count($r)}",
        "for $r in " + src + " let $t := $r.t group by $t return {\"t\": $t, \"sum\": sum($r.id)}",
        "count(for $a in " + src + " for $b in " + src + " where $a.t eq $b.t return $b.id)")) {
      final List<String> expected = QryRows.interpreter(fixture, query);
      assertEquals(expected, QryRows.wired(fixture, query), query);
    }
  }
}
