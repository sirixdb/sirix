/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexScan.Op;
import io.sirix.utils.NativeVectors;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

/**
 * Shared Vector-API compare kernel and dispatch thresholds for the column-sliced scan stages
 * ({@link ProjectionColumnScan}, {@link ProjectionColumnSegmentFoldScan}).
 *
 * <p>
 * <b>Measured basis</b> ({@code ProjectionFoldKernelBenchmark}, 512-bit species, 8 long lanes, ~50%
 * selectivity — the branchy scalar's worst case): the scalar compare-to-bitmask loop costs
 * ~4.1&nbsp;ns/row on dense words (the conditional {@code out |= 1L << k} is a loop-carried
 * dependence C2 cannot auto-vectorize, and the branch mispredicts), the vector compare
 * ~0.21&nbsp;ns/row — flat in density, because {@link VectorOperators#GT}-style lane compares plus
 * {@code toLong()} produce the mask word branch-free. The {@code numberOfTrailingZeros} walk stays
 * cheaper only on nearly-empty words (~6.5&nbsp;ns per set bit vs the vector's ~13&nbsp;ns fixed
 * cost per word), which is what the {@link #COMPARE_WALK_MAX_BITS} / {@link #FOLD_WALK_MAX_BITS}
 * crossovers encode.
 *
 * <p>
 * The mask-combining word ops themselves (presence ANDs, tree AND/OR, popcounts) stay bit-parallel
 * on plain longs — 64 rows per op is already the full register width, and the same profile showed
 * nothing to reclaim there.
 */
final class ProjectionVectorKernels {

  static final VectorSpecies<Long> SPECIES = LongVector.SPECIES_PREFERRED;
  static final int LANES = SPECIES.length();

  /**
   * Every lane mask, indexed by its own bit pattern.
   *
   * <p>
   * {@link VectorMask#fromLong} is not free on an ISA without mask registers: AVX-512 loads a bit
   * pattern straight into a k-register, AVX2 has to materialise a full-width lane mask from those
   * bits. In a fold that builds one mask per lane group, that materialisation dominated everything
   * else — measured at 4.9-10.9 ns/row against 0.117 ns/row for the same lane adds unmasked, a 46-98x
   * penalty for the mask alone.
   *
   * <p>
   * The domain is tiny, which is what makes the table possible at all: {@code LANES} lanes admit
   * exactly {@code 1 << LANES} distinct masks — 16 at 256-bit, 256 at 512-bit — so every mask the
   * kernels can ever need is enumerable up front and the per-group cost becomes an array load.
   * Measured 0.39-0.41 ns/row, flat in selectivity where the constructed form degraded with it.
   */
  private static final VectorMask<Long>[] LANE_MASKS = buildLaneMasks();

  /** Low {@code LANES} bits — the index into {@link #LANE_MASKS}. */
  private static final int LANE_MASK_INDEX = (1 << LANES) - 1;

  @SuppressWarnings("unchecked")
  private static VectorMask<Long>[] buildLaneMasks() {
    final VectorMask<Long>[] masks = new VectorMask[1 << LANES];
    for (int i = 0; i < masks.length; i++) {
      masks[i] = VectorMask.fromLong(SPECIES, i);
    }
    return masks;
  }

  /**
   * The lane mask for the low {@code LANES} bits of {@code bits} — a table load, not a construction.
   *
   * <p>
   * Drop-in for {@code VectorMask.fromLong(SPECIES, bits)}: {@code fromLong} already ignores bits
   * above the lane count, and masking to {@link #LANE_MASK_INDEX} reproduces that exactly.
   */
  static VectorMask<Long> laneMask(final long bits) {
    return LANE_MASKS[(int) bits & LANE_MASK_INDEX];
  }

  static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_PREFERRED;
  static final int INT_LANES = INT_SPECIES.length();

  /**
   * Sparse-word compare dispatch: at most this many candidate bits go to the ntz walk; denser words
   * take {@code candidates & compareWord(...)}. Measured crossover ≈ 2 set bits at 8 lanes (walk
   * 0.125&nbsp;ns/row at 1/64 vs vector 0.21; vector already ahead at 4/64) and ≈ 4 at 4 lanes, where
   * the vector's fixed per-word cost is the same but the same box ran it at half throughput. With
   * 128-bit vectors the dense arm is {@link #compareWordInLoop} (CONV-311), whose cost per word is
   * fixed as well. Its crossover to the walk was not measured, so it keeps the 4-lane value.
   */
  static final int COMPARE_WALK_MAX_BITS = LANES >= 8
      ? 2
      : 4;

  /**
   * Sparse-word aggregate-fold dispatch: at most this many surviving bits go to the ntz walk; denser
   * words take the masked vector accumulate. Measured crossover ≈ 8 set bits at both 8 and 4 lanes
   * (walk 0.099&nbsp;ns/row at 4/64 vs masked vector 0.194; vector 2.4× ahead by 16/64); sub-4-lane
   * species inherit it unmeasured.
   */
  static final int FOLD_WALK_MAX_BITS = 8;

  /**
   * {@link #COMPARE_WALK_MAX_BITS} for the INT-lane {@link #equalsIdWord} dispatch. Int species carry
   * twice the lanes of long species on the same register width, so the vector kernel's fixed per-word
   * cost halves relative to the walk at every width — the crossover scales with {@link #INT_LANES},
   * not {@link #LANES} (a 256-bit host has 4 long lanes but 8 int lanes, and gating the id compare by
   * the long threshold would walk words the int kernel already wins). Same measured basis and the
   * same sub-4-lane handling as above.
   */
  static final int COMPARE_WALK_MAX_BITS_INT = INT_LANES >= 8
      ? 2
      : 4;

  private ProjectionVectorKernels() {}

  /**
   * Branch-free compare of the 64 values {@code vals[rowBase .. rowBase + 64)} against the predicate,
   * returning the match bitmask (bit {@code k} ⇔ value {@code rowBase + k} matches). Callers must
   * guarantee the full 64-value window is readable; rows past the leaf's tail are handled by ANDing
   * the caller's tail-masked candidate word with the result, never inside the compare.
   */
  static long compareWord(final long[] vals, final int rowBase, final Op op, final long lit, final long high) {
    return switch (op) {
      case GT, LT, GE, LE, EQ, NE -> NativeVectors.WIDTH_256
          ? compareWordSingleBound(vals, rowBase, op, lit)
          : compareWordInLoop(vals, rowBase, op, lit, high);
      case BETWEEN_GT_LT, BETWEEN_GT_LE, BETWEEN_GE_LT, BETWEEN_GE_LE -> NativeVectors.WIDTH_256
          ? compareWordBetween(vals, rowBase, op, lit, high)
          : compareWordInLoop(vals, rowBase, op, lit, high);
      // A string op here is a routing defect — an all-zero mask would silently drop every row.
      case STR_LT, STR_LE, STR_GT, STR_GE, STR_CONTAINS ->
        throw new IllegalStateException("string op in the numeric compare kernel: " + op);
      // Membership in a key set is not a lane-wise compare; the slice kernel answers it before any
      // word reaches here.
      case KEY_IN -> throw new IllegalStateException("record-key set in the numeric compare kernel");
    };
  }

  /** {@link #compareWord} over a lane segment: the 64 values at byte offset {@code at}. */
  static long compareWordLane(final MemorySegment lane, final long at, final Op op, final long lit, final long high) {
    return switch (op) {
      case GT, LT, GE, LE, EQ, NE -> NativeVectors.WIDTH_256
          ? compareWordLaneSingleBound(lane, at, op, lit)
          : compareWordLaneInLoop(lane, at, op, lit, high);
      case BETWEEN_GT_LT, BETWEEN_GT_LE, BETWEEN_GE_LT, BETWEEN_GE_LE -> NativeVectors.WIDTH_256
          ? compareWordLaneBetween(lane, at, op, lit, high)
          : compareWordLaneInLoop(lane, at, op, lit, high);
      case STR_LT, STR_LE, STR_GT, STR_GE, STR_CONTAINS ->
        throw new IllegalStateException("string op in the numeric compare kernel: " + op);
      case KEY_IN -> throw new IllegalStateException("record-key set in the numeric compare kernel");
    };
  }

  /**
   * {@link #compareWord} as a loop without a branch per value, for processors whose vectors are not
   * {@linkplain NativeVectors#WIDTH_256 wide}: collecting a mask of two lanes into bits costs more
   * there than the comparison saves (CONV-311).
   */
  static long compareWordInLoop(final long[] vals, final int rowBase, final Op op, final long lit, final long high) {
    if (isEmpty(op, lit, high)) {
      return 0L;
    }
    final long lowest = lowest(op, lit);
    final long highest = highest(op, lit, high);
    long out = 0L;
    for (int k = 0; k < 64; k++) {
      final long value = vals[rowBase + k];
      out |= (value >= lowest && value <= highest
          ? 1L
          : 0L) << k;
    }
    return op == Op.NE
        ? ~out
        : out;
  }

  /** {@link #compareWordInLoop} over a lane segment. */
  static long compareWordLaneInLoop(final MemorySegment lane, final long at, final Op op, final long lit,
      final long high) {
    if (isEmpty(op, lit, high)) {
      return 0L;
    }
    final long lowest = lowest(op, lit);
    final long highest = highest(op, lit, high);
    long out = 0L;
    for (int k = 0; k < 64; k++) {
      final long value = lane.get(LANE_WORD, at + ((long) k << 3));
      out |= (value >= lowest && value <= highest
          ? 1L
          : 0L) << k;
    }
    return op == Op.NE
        ? ~out
        : out;
  }

  /**
   * Whether an open bound lies at the end of the range, where the inclusive one would wrap around.
   */
  private static boolean isEmpty(final Op op, final long lit, final long high) {
    return switch (op) {
      case GT -> lit == Long.MAX_VALUE;
      case LT -> lit == Long.MIN_VALUE;
      case BETWEEN_GT_LE -> lit == Long.MAX_VALUE;
      case BETWEEN_GE_LT -> high == Long.MIN_VALUE;
      case BETWEEN_GT_LT -> lit == Long.MAX_VALUE || high == Long.MIN_VALUE;
      default -> false;
    };
  }

  /** The lowest value in the interval of a predicate; NE is the complement of EQ's interval. */
  private static long lowest(final Op op, final long lit) {
    return switch (op) {
      case GE, EQ, NE, BETWEEN_GE_LT, BETWEEN_GE_LE -> lit;
      case GT, BETWEEN_GT_LT, BETWEEN_GT_LE -> lit + 1;
      case LT, LE -> Long.MIN_VALUE;
      default -> throw new IllegalStateException("not a numeric comparison: " + op);
    };
  }

  /** The highest value in the interval of a predicate. */
  private static long highest(final Op op, final long lit, final long high) {
    return switch (op) {
      case LE, EQ, NE -> lit;
      case LT -> lit - 1;
      case BETWEEN_GT_LE, BETWEEN_GE_LE -> high;
      case BETWEEN_GT_LT, BETWEEN_GE_LT -> high - 1;
      case GT, GE -> Long.MAX_VALUE;
      default -> throw new IllegalStateException("not a numeric comparison: " + op);
    };
  }

  private static final ValueLayout.OfLong LANE_WORD = ValueLayout.JAVA_LONG_UNALIGNED;
  private static final ByteOrder LANE_ORDER = ByteOrder.nativeOrder();

  private static long compareWordLaneSingleBound(final MemorySegment lane, final long at, final Op op, final long lit) {
    long out = 0L;
    switch (op) {
      case GT -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.GT, lit)
                           .toLong() << k;
        }
      }
      case LT -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.LT, lit)
                           .toLong() << k;
        }
      }
      case GE -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.GE, lit)
                           .toLong() << k;
        }
      }
      case LE -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.LE, lit)
                           .toLong() << k;
        }
      }
      case EQ -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.EQ, lit)
                           .toLong() << k;
        }
      }
      case NE -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER)
                           .compare(VectorOperators.NE, lit)
                           .toLong() << k;
        }
      }
      default -> throw new IllegalStateException("range op in compareWordLaneSingleBound: " + op);
    }
    return out;
  }

  private static long compareWordLaneBetween(final MemorySegment lane, final long at, final Op op, final long lit,
      final long high) {
    long out = 0L;
    switch (op) {
      case BETWEEN_GT_LT -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER);
          out |= v.compare(VectorOperators.GT, lit).and(v.compare(VectorOperators.LT, high)).toLong() << k;
        }
      }
      case BETWEEN_GT_LE -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER);
          out |= v.compare(VectorOperators.GT, lit).and(v.compare(VectorOperators.LE, high)).toLong() << k;
        }
      }
      case BETWEEN_GE_LT -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER);
          out |= v.compare(VectorOperators.GE, lit).and(v.compare(VectorOperators.LT, high)).toLong() << k;
        }
      }
      case BETWEEN_GE_LE -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromMemorySegment(SPECIES, lane, at + ((long) k << 3), LANE_ORDER);
          out |= v.compare(VectorOperators.GE, lit).and(v.compare(VectorOperators.LE, high)).toLong() << k;
        }
      }
      default -> throw new IllegalStateException("non-range op in compareWordLaneBetween: " + op);
    }
    return out;
  }

  /**
   * The five one-sided comparisons. Split from the range ones so each switch stays small; the
   * operator still reaches {@code compare} as a compile-time constant, which is what makes these
   * intrinsify.
   */
  private static long compareWordSingleBound(final long[] vals, final int rowBase, final Op op, final long lit) {
    long out = 0L;
    switch (op) {
      case GT -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.GT, lit).toLong() << k;
        }
      }
      case LT -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.LT, lit).toLong() << k;
        }
      }
      case GE -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.GE, lit).toLong() << k;
        }
      }
      case LE -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.LE, lit).toLong() << k;
        }
      }
      case EQ -> {
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.EQ, lit).toLong() << k;
        }
      }
      case NE -> {
        // VectorOperators.NE, not a complement of the EQ mask: the caller ANDs this word with its
        // tail-masked candidate word, but inverting here would still be one more op per word AND
        // would light the padding lanes of a partial window on the way.
        for (int k = 0; k < 64; k += LANES) {
          out |= LongVector.fromArray(SPECIES, vals, rowBase + k).compare(VectorOperators.NE, lit).toLong() << k;
        }
      }
      default ->
        // A default that RETURNS is a default that answers: an unlisted op would yield the
        // all-zero mask — "no row matched" — instead of failing. Throw.
        throw new IllegalStateException("non-single-bound op in compareWordSingleBound: " + op);
    }
    return out;
  }

  /** The four range comparisons, each a pair of constant-operator compares AND-ed per lane. */
  private static long compareWordBetween(final long[] vals, final int rowBase, final Op op, final long lit,
      final long high) {
    long out = 0L;
    switch (op) {
      case BETWEEN_GT_LT -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromArray(SPECIES, vals, rowBase + k);
          out |= v.compare(VectorOperators.GT, lit).and(v.compare(VectorOperators.LT, high)).toLong() << k;
        }
      }
      case BETWEEN_GT_LE -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromArray(SPECIES, vals, rowBase + k);
          out |= v.compare(VectorOperators.GT, lit).and(v.compare(VectorOperators.LE, high)).toLong() << k;
        }
      }
      case BETWEEN_GE_LT -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromArray(SPECIES, vals, rowBase + k);
          out |= v.compare(VectorOperators.GE, lit).and(v.compare(VectorOperators.LT, high)).toLong() << k;
        }
      }
      case BETWEEN_GE_LE -> {
        for (int k = 0; k < 64; k += LANES) {
          final LongVector v = LongVector.fromArray(SPECIES, vals, rowBase + k);
          out |= v.compare(VectorOperators.GE, lit).and(v.compare(VectorOperators.LE, high)).toLong() << k;
        }
      }
      default ->
        // Same discipline as the single-bound switch: an unlisted op must fail, not answer
        // with the all-zero "no row matched" mask.
        throw new IllegalStateException("non-range op in compareWordBetween: " + op);
    }
    return out;
  }

  /**
   * Branch-free dict-id equality over the 64 ids {@code ids[rowBase .. rowBase + 64)}, returning the
   * match bitmask — the string-EQ twin of {@link #compareWord}. Measured 8× over the shipped ntz walk
   * on dense words (1.54 vs 0.19&nbsp;ns/row, 16 int lanes) and flat in density, with the walk ahead
   * only below the {@link #COMPARE_WALK_MAX_BITS_INT} crossover. The same full-window contract
   * applies: callers guarantee 64 readable ids and AND their tail-masked candidate word with the
   * result.
   */
  static long equalsIdWord(final int[] ids, final int rowBase, final int targetId) {
    if (!NativeVectors.WIDTH_256) {
      return equalsIdWordInLoop(ids, rowBase, targetId);
    }
    long out = 0L;
    for (int k = 0; k < 64; k += INT_LANES) {
      out |= IntVector.fromArray(INT_SPECIES, ids, rowBase + k).compare(VectorOperators.EQ, targetId).toLong() << k;
    }
    return out;
  }

  /** {@link #equalsIdWord} as a loop, for the reason {@link #compareWordInLoop} gives. */
  static long equalsIdWordInLoop(final int[] ids, final int rowBase, final int targetId) {
    long out = 0L;
    for (int k = 0; k < 64; k++) {
      out |= (ids[rowBase + k] == targetId
          ? 1L
          : 0L) << k;
    }
    return out;
  }
}
