/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexScan.Op;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The match word of 64 projection values against a plain model (CONV-311, clause 3): bit {@code k}
 * is set exactly when value {@code k} satisfies the predicate. The kernel runs in the form this
 * JVM's vector width selects, and the loop is also called directly, so a machine with wide vectors
 * tests it.
 */
@Verifies("CONV-311")
final class MatchWordPropertyTest {

  private static final int WORD = 64;

  @Property(tries = 2_000)
  void everyFormAnswersTheModel(@ForAll("values") @Size(WORD) final List<Long> values,
      @ForAll("numericOps") final Op op, @ForAll("bounds") final long lit, @ForAll("bounds") final long high,
      @ForAll @IntRange(max = 9) final int rowBase) {
    long expected = 0L;
    final long[] column = new long[rowBase + WORD + 1];
    // What lies around the 64 values must not reach the word.
    Arrays.fill(column, lit);
    for (int k = 0; k < WORD; k++) {
      column[rowBase + k] = values.get(k);
      if (matches(op, values.get(k), lit, high)) {
        expected |= 1L << k;
      }
    }
    final byte[] bytes = new byte[column.length * Long.BYTES];
    final MemorySegment lane = MemorySegment.ofArray(bytes);
    for (int i = 0; i < column.length; i++) {
      lane.set(ValueLayout.JAVA_LONG_UNALIGNED, (long) i << 3, column[i]);
    }
    final long at = (long) rowBase << 3;
    assertEquals(expected, ProjectionVectorKernels.compareWord(column, rowBase, op, lit, high), "array kernel");
    assertEquals(expected, ProjectionVectorKernels.compareWordLane(lane, at, op, lit, high), "lane kernel");
    assertEquals(expected, ProjectionVectorKernels.compareWordInLoop(column, rowBase, op, lit, high), "array loop");
    assertEquals(expected, ProjectionVectorKernels.compareWordLaneInLoop(lane, at, op, lit, high), "lane loop");
  }

  @Property(tries = 1_000)
  void everyFormOfTheIdWordAnswersTheModel(@ForAll @Size(WORD) final List<@IntRange(min = -2, max = 2) Integer> values,
      @ForAll @IntRange(min = -2, max = 2) final int target, @ForAll @IntRange(max = 17) final int rowBase) {
    long expected = 0L;
    final int[] ids = new int[rowBase + WORD + 1];
    Arrays.fill(ids, target);
    for (int k = 0; k < WORD; k++) {
      ids[rowBase + k] = values.get(k);
      if (values.get(k) == target) {
        expected |= 1L << k;
      }
    }
    assertEquals(expected, ProjectionVectorKernels.equalsIdWord(ids, rowBase, target), "kernel");
    assertEquals(expected, ProjectionVectorKernels.equalsIdWordInLoop(ids, rowBase, target), "loop");
  }

  private static boolean matches(final Op op, final long value, final long lit, final long high) {
    return switch (op) {
      case GT -> value > lit;
      case LT -> value < lit;
      case GE -> value >= lit;
      case LE -> value <= lit;
      case EQ -> value == lit;
      case NE -> value != lit;
      case BETWEEN_GT_LT -> value > lit && value < high;
      case BETWEEN_GT_LE -> value > lit && value <= high;
      case BETWEEN_GE_LT -> value >= lit && value < high;
      case BETWEEN_GE_LE -> value >= lit && value <= high;
      default -> throw new IllegalArgumentException("not a numeric comparison: " + op);
    };
  }

  @Provide
  Arbitrary<Op> numericOps() {
    return Arbitraries.of(Op.GT, Op.LT, Op.GE, Op.LE, Op.EQ, Op.NE, Op.BETWEEN_GT_LT, Op.BETWEEN_GT_LE,
        Op.BETWEEN_GE_LT, Op.BETWEEN_GE_LE);
  }

  /**
   * Few distinct values, so that equal ones are common, and both ends of the range, where a bound
   * wraps.
   */
  @Provide
  Arbitrary<Long> bounds() {
    return Arbitraries.oneOf(Arbitraries.longs().between(-3L, 3L),
        Arbitraries.of(Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE - 1, Long.MAX_VALUE), Arbitraries.longs());
  }

  @Provide
  Arbitrary<List<Long>> values() {
    return bounds().list().ofSize(WORD);
  }
}
