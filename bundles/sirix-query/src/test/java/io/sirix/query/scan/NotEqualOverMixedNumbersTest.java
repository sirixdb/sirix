/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code ne} over a field that has whole numbers and others, whose pages are read record by record. It is true for each
 * other number of any type, and for no record without a number. See the bug report "ne over mixed numbers".
 */
final class NotEqualOverMixedNumbersTest {

  private static final int RECORDS = 300;

  @TempDir
  Path directory;

  /** Every fourth record has a 2; one record has {@code other}, and two have no number. */
  private static String document(final String other) {
    final StringBuilder json = new StringBuilder("[{\"id\":0,\"v\":").append(other)
                                                                   .append("},{\"id\":1},{\"id\":2,\"v\":\"2\"}");
    for (int i = 3; i < RECORDS; i++) {
      json.append(",{\"id\":").append(i).append(",\"v\":").append(i % 4).append('}');
    }
    return json.append(']').toString();
  }

  @ParameterizedTest
  @CsvSource({"2.5, 2, 1", "2.0, 2, 0", "2.5e0, 2, 1", "2.0e0, 2, 0", "2.5, 9223372036854775807, 1",
      "2.5, -5, 1"})
  void neIsTrueForEveryOtherNumberAndForNothingElse(final String other, final long literal, final int othersThatDiffer) {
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
      store.create("db", "r", document(other));
      assertEquals(expected, count(chain, context, "$u.v ne " + literal));
      assertEquals(RECORDS - expected, count(chain, context, "not($u.v ne " + literal + ")"));
      assertEquals(expectedAbove, count(chain, context, "$u.v ne " + literal + " and $u.id gt 100"));
    }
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
