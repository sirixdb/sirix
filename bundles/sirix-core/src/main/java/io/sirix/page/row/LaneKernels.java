/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

import java.lang.foreign.MemorySegment;
import java.nio.ByteOrder;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * The loops over one lane of a row page (FMT-279, rule 2): the code of row <em>r</em> starts at bit
 * <em>b + r · s</em> and has <em>w</em> bits. Four codes that follow each other always lie in 32
 * bytes, because a word of FMT-264 has at most 56 bits, or 64 and then starts at a whole byte. So
 * one load, one permutation of bytes, one shift and one mask give four codes. Which bytes they are
 * repeats every eight rows, for eight strides are whole bytes.
 *
 * <p>
 * Codes are unsigned. Every loop has a scalar form with the same answer, which also takes the rows
 * whose 32 bytes would leave the memory.
 *
 * <p>
 * The vectors of a loop are written out in it: a method that gives one back makes an object of it
 * wherever the compiler does not take the method into its caller.
 */
final class LaneKernels {

  private static final VectorSpecies<Long> LONGS = LongVector.SPECIES_256;
  private static final VectorSpecies<Byte> BYTES = ByteVector.SPECIES_256;
  private static final int LANES = 4;
  private static final int VECTOR_BYTES = 32;
  /** Below this the setup costs more than the loop. */
  static final int FEWEST_ROWS = 16;
  static final boolean HAS_VECTORS = LongVector.SPECIES_PREFERRED.vectorByteSize() >= VECTOR_BYTES;

  /**
   * For a first bit of 0 to 7 and a stride of 0 to 64, which bytes four codes start at and how far to
   * shift.
   */
  record Plan(VectorShuffle<Byte> bytes, LongVector shifts) {
  }

  private static final AtomicReferenceArray<Plan> PLANS = new AtomicReferenceArray<>(8 * (Long.SIZE + 1));

  private LaneKernels() {}

  /** The plan for a first bit and a stride, which is made once. */
  static Plan plan(final int firstBit, final int stride) {
    final int at = stride << 3 | firstBit;
    final Plan known = PLANS.getAcquire(at);
    if (known != null) {
      return known;
    }
    final Plan made = makePlan(firstBit, stride);
    PLANS.setRelease(at, made);
    return made;
  }

  static Plan makePlan(final int firstBit, final int stride) {
    final int[] bytes = new int[VECTOR_BYTES];
    final long[] shifts = new long[LANES];
    for (int lane = 0; lane < LANES; lane++) {
      final int bit = firstBit + lane * stride;
      shifts[lane] = bit & 7;
      for (int i = 0; i < Long.BYTES; i++) {
        // What stands behind the 32 bytes belongs to no code; any byte will do, for the mask takes it off.
        bytes[lane * Long.BYTES + i] = Math.min((bit >>> 3) + i, VECTOR_BYTES - 1);
      }
    }
    return new Plan(VectorShuffle.fromArray(BYTES, bytes, 0), LongVector.fromArray(LONGS, shifts, 0));
  }

  static long mask(final int width) {
    return width >= Long.SIZE
        ? -1L
        : (1L << width) - 1;
  }

  private static long code(final MemorySegment memory, final long bit, final long mask) {
    return memory.get(LE.LONG, bit >>> 3) >>> (bit & 7) & mask;
  }

  /** How many of the first rows, a multiple of eight, may be read 32 bytes at a time. */
  static int vectorRows(final MemorySegment memory, final long firstBit, final int stride, final int rows) {
    if (!HAS_VECTORS || rows < FEWEST_ROWS) {
      return 0;
    }
    final int whole = rows & -8;
    return (firstBit + (long) (whole - LANES) * stride >>> 3) + VECTOR_BYTES <= memory.byteSize()
        ? whole
        : 0;
  }

  /**
   * Take the codes of a lane out.
   *
   * @param firstBit of the memory
   * @param target gets a code for each row
   */
  static void decode(final MemorySegment memory, final long firstBit, final int stride, final int width, final int rows,
      final long[] target) {
    final long mask = mask(width);
    int row = vectorRows(memory, firstBit, stride, rows);
    if (row != 0) {
      final Plan even = plan((int) firstBit & 7, stride);
      final Plan odd = plan((int) (firstBit + LANES * stride) & 7, stride);
      final LongVector masks = LongVector.broadcast(LONGS, mask);
      for (int at = 0; at < row; at += 2 * LANES) {
        final long bit = firstBit + (long) at * stride;
        final long next = bit + LANES * stride;
        ByteVector.fromMemorySegment(BYTES, memory, bit >>> 3, ByteOrder.LITTLE_ENDIAN)
                  .rearrange(even.bytes)
                  .reinterpretAsLongs()
                  .lanewise(VectorOperators.LSHR, even.shifts)
                  .and(masks)
                  .intoArray(target, at);
        ByteVector.fromMemorySegment(BYTES, memory, next >>> 3, ByteOrder.LITTLE_ENDIAN)
                  .rearrange(odd.bytes)
                  .reinterpretAsLongs()
                  .lanewise(VectorOperators.LSHR, odd.shifts)
                  .and(masks)
                  .intoArray(target, at + LANES);
      }
    }
    for (long bit = firstBit + (long) row * stride; row < rows; row++, bit += stride) {
      target[row] = code(memory, bit, mask);
    }
  }

  /**
   * Which codes lie in a range.
   *
   * @param low the smallest code that does, unsigned
   * @param high the largest, unsigned and not below {@code low}
   * @param target gets a bit for each row, in ⌈rows / 64⌉ words
   */
  // Sonar S107: the operands of a hot path are passed one by one so that they stay in registers. An
  // operand object would cost a load at every use.
  @SuppressWarnings("java:S107")
  static void select(final MemorySegment memory, final long firstBit, final int stride, final int width, final int rows,
      final long low, final long high, final long[] target) {
    final long mask = mask(width);
    final long span = high - low;
    int row = vectorRows(memory, firstBit, stride, rows);
    if (row != 0) {
      final Plan even = plan((int) firstBit & 7, stride);
      final Plan odd = plan((int) (firstBit + LANES * stride) & 7, stride);
      final LongVector masks = LongVector.broadcast(LONGS, mask);
      long word = 0;
      for (int at = 0; at < row; at += 2 * LANES) {
        final long bit = firstBit + (long) at * stride;
        final long next = bit + LANES * stride;
        // low <= code <= high is code - low <= high - low without signs.
        final long four = ByteVector.fromMemorySegment(BYTES, memory, bit >>> 3, ByteOrder.LITTLE_ENDIAN)
                                    .rearrange(even.bytes)
                                    .reinterpretAsLongs()
                                    .lanewise(VectorOperators.LSHR, even.shifts)
                                    .and(masks)
                                    .sub(low)
                                    .compare(VectorOperators.ULE, span)
                                    .toLong();
        final long more = ByteVector.fromMemorySegment(BYTES, memory, next >>> 3, ByteOrder.LITTLE_ENDIAN)
                                    .rearrange(odd.bytes)
                                    .reinterpretAsLongs()
                                    .lanewise(VectorOperators.LSHR, odd.shifts)
                                    .and(masks)
                                    .sub(low)
                                    .compare(VectorOperators.ULE, span)
                                    .toLong();
        word |= (four | more << LANES) << at;
        if ((at & 56) == 56) {
          target[at >>> 6] = word;
          word = 0;
        }
      }
      if ((row & 63) != 0) {
        target[row >>> 6] = word;
      }
    }
    for (long bit = firstBit + (long) row * stride; row < rows; row++, bit += stride) {
      if ((row & 63) == 0) {
        target[row >>> 6] = 0;
      }
      final long in = Long.compareUnsigned(code(memory, bit, mask) - low, span) <= 0
          ? 1L
          : 0L;
      target[row >>> 6] |= in << row;
    }
  }
}
