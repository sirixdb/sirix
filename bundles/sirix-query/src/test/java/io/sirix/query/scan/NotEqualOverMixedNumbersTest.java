/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@code ne} over a field that has whole numbers and others, whose pages are read record by record.
 * It is true for each other number of any type, and for no record without a number. See the bug
 * report "ne over mixed numbers".
 */
final class NotEqualOverMixedNumbersTest {

  private static final int RECORDS = 300;

  @TempDir
  Path directory;

  /** Every fourth record has a 2; one record has {@code first}, one has no number, and one is {@code third}. */
  private static String document(final String first, final String third) {
    final StringBuilder json =
        new StringBuilder("[{\"id\":0,\"v\":").append(first).append("},{\"id\":1},").append(third);
    for (int i = 3; i < RECORDS; i++) {
      json.append(",{\"id\":").append(i).append(",\"v\":").append(i % 4).append('}');
    }
    return json.append(']').toString();
  }

  @ParameterizedTest
  @CsvSource({"2.5, 2, 1", "2.0, 2, 0", "2.5e0, 2, 1", "2.0e0, 2, 0", "2.5, 9223372036854775807, 1", "2.5, -5, 1"})
  void neIsTrueForEveryOtherNumberAndForNothingElse(final String other, final long literal,
      final int othersThatDiffer) {
    int expected = othersThatDiffer;
    int expectedAbove = 0;
    for (int i = 3; i < RECORDS; i++) {
      if (i % 4 != literal) {
        expected++;
        expectedAbove += i > 100
            ? 1
            : 0;
      }
    }
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      store.create("db", "r", document(other, "{\"id\":2}"));
      assertEquals(expected, count(chain, context, "$u.v ne " + literal));
      assertEquals((long) RECORDS - expected, count(chain, context, "not($u.v ne " + literal + ")"));
      assertEquals(expectedAbove, count(chain, context, "$u.v ne " + literal + " and $u.id gt 100"));
    }
  }

  /** A text is not comparable with a number, whatever the numbers beside it are (QRY-208). */
  @ParameterizedTest
  @ValueSource(strings = {"2.5", "2.0", "2.5e0", "2"})
  void aTextBesideTheNumbersIsATypeError(final String other) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      store.create("db", "r", document(other, "{\"id\":2,\"v\":\"2\"}"));
      for (final String predicate : new String[] {"$u.v ne 2", "not($u.v ne 2)"}) {
        final QueryException refused = assertThrows(QueryException.class, () -> count(chain, context, predicate));
        assertEquals("XPTY0004", refused.getCode().getLocalName());
      }
    }
  }

  /**
   * No whole number is 2.5, so {@code ne 2.5} is true for each of them; {@code ne 2.0} is the same as
   * {@code ne 2}. Also where a projection has the field, which takes the comparison over as one of
   * whole numbers.
   */
  @ParameterizedTest
  @CsvSource({"5, 2.5, 100", "5, 2.0, 75", "5, 2.5e0, 100", "5, -0.5, 100", "5, 99999999999999999999.5, 100",
      "2.5, 2.5, 99", "2.5e0, 2.5, 99", "2.5, 3.0, 75", "2.25, 2.5, 100"})
  void neWithAFractionIsTrueForEveryWholeNumber(final String first, final String literal, final int expected) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final StringBuilder json = new StringBuilder("[{\"id\":0,\"v\":").append(first).append('}');
      for (int i = 1; i < 100; i++) {
        json.append(",{\"id\":").append(i).append(",\"v\":").append(i % 4).append('}');
      }
      store.create("db", "r", json.append(']').toString());
      requireNe(chain, context, literal, expected);
      new Query(chain, "let $doc := jn:doc('db','r') return jn:create-projection-index($doc, '/[]', "
          + "('/[]/id', '/[]/v'), ('long', 'long'))").execute(context);
      requireNe(chain, context, literal, expected);
    }
  }

  private static void requireNe(final SirixCompileChain chain, final SirixQueryContext context, final String literal,
      final int expected) {
    assertEquals(expected, count(chain, context, "$u.v ne " + literal));
    assertEquals(100L - expected, count(chain, context, "not($u.v ne " + literal + ") and $u.id ge 0"));
  }

  private static long count(final SirixCompileChain chain, final SirixQueryContext context, final String predicate) {
    final StringWriter answer = new StringWriter();
    try (PrintWriter out = new PrintWriter(answer)) {
      new StringSerializer(out).serialize(
          new Query(chain, "count(for $u in jn:doc('db','r')[] where " + predicate + " return $u)").execute(context));
    }
    return Long.parseLong(answer.toString());
  }
}
