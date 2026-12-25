/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.utils.NativeVectors;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.ShortVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;

/**
 * The subset search of {@link SparsePartialKeys} for processors without 256-bit vectors (CONV-310):
 * bit {@code i} of a result is set if every bit of entry {@code i} is set in the key. With 128-bit
 * vectors it is a loop over blocks of 16 bytes, the fastest form without allocation there
 * ({@code HotPartialKeyKernelBenchmark}); without them it is the plain loop.
 *
 * <p>
 * The vector forms read whole blocks: the storage holds {@link SparsePartialKeys#MAX_ENTRIES}
 * elements, whatever {@code count} says, and stale elements past {@code count} are masked out.
 */
final class NarrowSubsetSearch {
  private static final VectorSpecies<Byte> BYTE_SPECIES = ByteVector.SPECIES_128;
  private static final VectorSpecies<Short> SHORT_SPECIES = ShortVector.SPECIES_128;
  private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_128;

  private NarrowSubsetSearch() {}

  static int search(final byte[] entries, final int count, final byte key) {
    return NativeVectors.WIDTH_128
        ? vectorSearch(entries, count, key)
        : scalarSearch(entries, count, key);
  }

  static int search(final short[] entries, final int count, final short key) {
    return NativeVectors.WIDTH_128
        ? vectorSearch(entries, count, key)
        : scalarSearch(entries, count, key);
  }

  static int search(final int[] entries, final int count, final int key) {
    return NativeVectors.WIDTH_128
        ? vectorSearch(entries, count, key)
        : scalarSearch(entries, count, key);
  }

  static int vectorSearch(final byte[] entries, final int count, final byte key) {
    final ByteVector search = ByteVector.broadcast(BYTE_SPECIES, key);
    int result = 0;
    for (int i = 0; i < count; i += 16) {
      final ByteVector block = ByteVector.fromArray(BYTE_SPECIES, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int vectorSearch(final short[] entries, final int count, final short key) {
    final ShortVector search = ShortVector.broadcast(SHORT_SPECIES, key);
    int result = 0;
    for (int i = 0; i < count; i += 8) {
      final ShortVector block = ShortVector.fromArray(SHORT_SPECIES, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int vectorSearch(final int[] entries, final int count, final int key) {
    final IntVector search = IntVector.broadcast(INT_SPECIES, key);
    int result = 0;
    for (int i = 0; i < count; i += 4) {
      final IntVector block = IntVector.fromArray(INT_SPECIES, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int scalarSearch(final byte[] entries, final int count, final byte key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int scalarSearch(final short[] entries, final int count, final short key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int scalarSearch(final int[] entries, final int count, final int key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  /** The lowest {@code count} bits; a long shift, because {@code count} can be 32. */
  private static int live(final int count) {
    return (int) ((1L << count) - 1);
  }
}
