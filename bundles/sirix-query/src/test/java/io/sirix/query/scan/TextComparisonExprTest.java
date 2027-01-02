/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.QueryContext;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Int32;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.sequence.BaseIter;
import io.brackit.query.sequence.LazySequence;
import io.brackit.query.util.ExprUtil;
import io.sirix.query.compiler.expression.TextComparisonExpr;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-208: {@code ne} compares two items, {@code !=} any item of one side with any of the other.
 */
@Verifies("QRY-208")
final class TextComparisonExprTest {

  private int opened;
  private int closed;

  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', quoteCharacter = '"', nullValues = "-",
      value = {"1 ne 2 | true", "1 ne 1 | false", "'a' ne 'b' | true", "'a' ne 'a' | false", "() ne 1 | -",
          "1 ne () | -", "'a' ne 1 | error err:XPTY0004", "(1 eq 1) ne 'a' | error err:XPTY0004", "1 != 2 | true",
          "1 != 1 | false", "() != 1 | false", "1 != () | false", "() != () | false", "(1, 1) != 1 | false",
          "(1, 2) != 1 | true", "1 != (1, 1) | false", "1 != (1, 2) | true", "(1, 1) != (1, 1) | false",
          "(1, 2) != (1, 2) | true", "(2, 'a') != 1 | true", "('a', 2) != 1 | error err:XPTY0004",
          "1 != (1, 'a') | error err:XPTY0004", "xs:untypedAtomic('1') != 1 | false",
          "xs:untypedAtomic('2') != 1 | true"})
  @DisplayName("each answer is the one of the language, over single values and over sequences")
  void theAnswerIsTheOneOfTheLanguage(final String comparison, final String expected) throws Exception {
    assertEquals(expected == null
        ? List.of()
        : List.of(expected), answer(comparison));
  }

  @Test
  @DisplayName("ne refuses a sequence as eq does")
  void aSequenceIsRefusedAsByTheOtherOperators() throws Exception {
    final List<String> refusal = answer("(1, 2) eq 1");
    assertTrue(refusal.get(0).startsWith(QryRows.ERROR), refusal::toString);
    assertEquals(refusal, answer("(1, 2) ne 1"));
    assertEquals(refusal, answer("1 ne (1, 2)"));
  }

  private static List<String> answer(final String query) throws Exception {
    final QryFixture fixture = new QryFixture(Files.createTempDirectory("sirix-qry-differ-"), "qry-differ-db");
    try {
      return QryRows.interpreter(fixture, query);
    } finally {
      fixture.drop();
    }
  }

  @Test
  @DisplayName("each sequence that is opened is closed, whether the comparison ends early or not")
  void everySequenceIsClosed() {
    assertEquals(Bool.FALSE, compared(new int[] {1, 1}, new int[] {1, 1}));
    assertEquals(3, opened, "the left side once, the right side for each of its items");
    assertEquals(opened, closed);

    assertEquals(Bool.TRUE, compared(new int[] {1, 2, 3}, new int[] {1, 1}));
    assertEquals(3 + 3, opened, "the second item differs");
    assertEquals(opened, closed);
  }

  private Item compared(final int[] left, final int[] right) {
    return new TextComparisonExpr(constant(left), constant(right), true).evaluateToItem(null, null);
  }

  private Expr constant(final int[] numbers) {
    final Sequence sequence = new LazySequence() {
      @Override
      public Iter iterate() {
        opened++;
        return new BaseIter() {
          private int next;

          @Override
          public Item next() {
            return next == numbers.length
                ? null
                : new Int32(numbers[next++]);
          }

          @Override
          public void close() {
            closed++;
          }
        };
      }
    };
    return new Expr() {
      @Override
      public Sequence evaluate(final QueryContext ctx, final Tuple tuple) {
        return sequence;
      }

      @Override
      public Item evaluateToItem(final QueryContext ctx, final Tuple tuple) {
        return ExprUtil.asItem(sequence);
      }

      @Override
      public boolean isUpdating() {
        return false;
      }

      @Override
      public boolean isVacuous() {
        return false;
      }
    };
  }
}
