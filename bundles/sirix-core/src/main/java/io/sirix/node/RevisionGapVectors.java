/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.utils.NativeVectors;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

import java.lang.foreign.MemorySegment;

/**
 * Turns whole blocks of gaps into revisions, eight at a time. A class of its own, because its first
 * use starts the Vector API: {@link RevisionListCodec} comes here only when
 * {@link BitUnpackSimd#vectorProfitable} says so.
 */
final class RevisionGapVectors {

  /** Whether the processor has the vectors that this class is written for (CONV-310). */
  static final boolean NATIVE = NativeVectors.WIDTH_256;

  /** The widest gaps of which a word holds eight. */
  static final int WIDEST_OF_EIGHT = Byte.SIZE;

  /** The widest gaps of which a word holds four behind up to seven other bits. */
  static final int WIDEST = 14;
  /** How many revisions one step yields. */
  private static final int STEP = 8;

  private static final VectorSpecies<Long> LONGS = LongVector.SPECIES_256;
  private static final VectorSpecies<Integer> INTS = IntVector.SPECIES_256;

  /**
   * By width: where the first gap of each pair begins, in a word of eight gaps, or in two words of
   * four where eight are too many for one.
   */
  private static final LongVector[] PAIRS = new LongVector[WIDEST + 1];
  static {
    for (int width = 0; width <= WIDEST; width++) {
      final long third = width <= Byte.SIZE
          ? 4L * width
          : 0;
      PAIRS[width] = LongVector.fromArray(LONGS, new long[] {0, 2L * width, third, third + 2L * width}, 0);
    }
  }

  private static final VectorMask<Long> SECOND_WORD = VectorMask.fromValues(LONGS, false, false, true, true);
  private static final VectorShuffle<Integer> SECOND_OF_FOUR = VectorShuffle.fromValues(INTS, 0, 0, 1, 1, 4, 4, 5, 5);
  private static final IntVector UPPER_OF_FOUR = IntVector.fromArray(INTS, new int[] {0, 0, -1, -1, 0, 0, -1, -1}, 0);
  private static final VectorShuffle<Integer> FOURTH = VectorShuffle.fromValues(INTS, 3, 3, 3, 3, 3, 3, 3, 3);
  private static final IntVector UPPER_HALF = IntVector.fromArray(INTS, new int[] {0, 0, 0, 0, -1, -1, -1, -1}, 0);
  private static final VectorShuffle<Integer> LAST = VectorShuffle.fromValues(INTS, 7, 7, 7, 7, 7, 7, 7, 7);
  /** Gaps are stored less one. */
  private static final IntVector ONES = IntVector.fromArray(INTS, new int[] {1, 2, 3, 4, 5, 6, 7, 8}, 0);

  private RevisionGapVectors() {}

  /**
   * Turn the first gaps of a block into revisions.
   *
   * @param width bits of each gap in the lane, at most {@link #WIDEST_OF_EIGHT}
   * @param revisions holds the high bits of the outliers from {@code from} on, and 0 for every other
   *        gap
   * @param size how many, a multiple of 8
   * @param revision the revision in front of the block
   */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  static void addGaps(final MemorySegment source, final long lane, final int width, final int[] revisions,
      final int from, final int size, final int revision) {
    final LongVector pairs = PAIRS[width];
    final long low = (1L << width) - 1;
    IntVector before = IntVector.broadcast(INTS, revision);
    for (int i = 0; i < size; i += STEP) {
      // Eight gaps take whole bytes: as many as a gap has bits.
      final LongVector packed = LongVector.broadcast(LONGS, source.get(LE.LONG, lane + (long) (i >>> 3) * width));
      final LongVector pair = packed.lanewise(VectorOperators.LSHR, pairs);
      final IntVector gaps = pair.and(low)
                                 .or(pair.lanewise(VectorOperators.LSHL, Integer.SIZE - width).and(low << Integer.SIZE))
                                 .reinterpretAsInts()
                                 .add(IntVector.fromArray(INTS, revisions, from + i));
      // Each step adds to a gap what the sums of twice as many need.
      final IntVector two =
          gaps.add(gaps.reinterpretAsLongs().lanewise(VectorOperators.LSHL, Integer.SIZE).reinterpretAsInts());
      final IntVector four = two.add(two.rearrange(SECOND_OF_FOUR).and(UPPER_OF_FOUR));
      final IntVector eight = four.add(four.rearrange(FOURTH).and(UPPER_HALF)).add(ONES).add(before);
      eight.intoArray(revisions, from + i);
      before = eight.rearrange(LAST);
    }
  }

  /**
   * {@link #addGaps} for gaps from there up to {@link #WIDEST} bits, which take two words for eight.
   * It repeats the steps because a call that takes vectors makes an object of each when the compiler
   * does not inline it, and because a choice within the loop slows the usual one.
   */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  static void addWideGaps(final MemorySegment source, final long lane, final int width, final int[] revisions,
      final int from, final int size, final int revision) {
    final LongVector pairs = PAIRS[width];
    final long low = (1L << width) - 1;
    IntVector before = IntVector.broadcast(INTS, revision);
    for (int i = 0; i < size; i += STEP) {
      final long at = lane + (long) (i >>> 3) * width;
      final long next = source.get(LE.LONG, at + (width >>> 1)) >>> (width & 1) * 4;
      final LongVector packed = LongVector.broadcast(LONGS, source.get(LE.LONG, at)).blend(next, SECOND_WORD);
      final LongVector pair = packed.lanewise(VectorOperators.LSHR, pairs);
      final IntVector gaps = pair.and(low)
                                 .or(pair.lanewise(VectorOperators.LSHL, Integer.SIZE - width).and(low << Integer.SIZE))
                                 .reinterpretAsInts()
                                 .add(IntVector.fromArray(INTS, revisions, from + i));
      // Each step adds to a gap what the sums of twice as many need.
      final IntVector two =
          gaps.add(gaps.reinterpretAsLongs().lanewise(VectorOperators.LSHL, Integer.SIZE).reinterpretAsInts());
      final IntVector four = two.add(two.rearrange(SECOND_OF_FOUR).and(UPPER_OF_FOUR));
      final IntVector eight = four.add(four.rearrange(FOURTH).and(UPPER_HALF)).add(ONES).add(before);
      eight.intoArray(revisions, from + i);
      before = eight.rearrange(LAST);
    }
  }
}
