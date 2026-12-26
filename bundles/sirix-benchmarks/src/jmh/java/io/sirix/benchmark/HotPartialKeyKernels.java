/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.ShortVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

/**
 * The forms a partial-key kernel of the HOT index can take, side by side, for
 * {@link HotPartialKeyKernelBenchmark}: the plain loop, a loop without branches, eight byte lanes
 * in a {@code long}, 128-bit vectors and 256-bit vectors. Arrays hold 32 elements like the pages'.
 *
 * <p>
 * <em>subset</em> is the search of an indirect node ({@code (key & entry) == entry}),
 * <em>equal</em> the search of a leaf's routing index, <em>gather</em> the extraction of a
 * multi-mask node's key bytes.
 */
final class HotPartialKeyKernels {
  static final int CAPACITY = 32;

  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long LOW_BITS = 0x7F7F7F7F7F7F7F7FL;
  private static final long HIGH_BITS = 0x8080808080808080L;
  private static final long REPEAT_BYTE = 0x0101010101010101L;
  /** Moves bit 0 of byte lane i to bit 56 + i. */
  private static final long LANES_TO_TOP_BYTE = 0x0102040810204080L;

  private static final VectorSpecies<Byte> B128 = ByteVector.SPECIES_128;
  private static final VectorSpecies<Short> S128 = ShortVector.SPECIES_128;
  private static final VectorSpecies<Integer> I128 = IntVector.SPECIES_128;
  private static final VectorSpecies<Byte> B256 = ByteVector.SPECIES_256;
  private static final VectorSpecies<Short> S256 = ShortVector.SPECIES_256;
  private static final VectorSpecies<Integer> I256 = IntVector.SPECIES_256;

  private HotPartialKeyKernels() {}

  private static int live(final int count) {
    return (int) ((1L << count) - 1);
  }

  // ----- subset, bytes -----

  static int subsetScalar(final byte[] entries, final int count, final byte key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int subsetBranchless(final byte[] entries, final int count, final byte key) {
    final int absent = ~key & 0xFF;
    int result = 0;
    for (int i = 0; i < count; i++) {
      result |= ((entries[i] & absent) - 1 >>> 31) << i;
    }
    return result;
  }

  static int subsetWords(final byte[] entries, final int count, final byte key) {
    final long absent = (~key & 0xFFL) * REPEAT_BYTE;
    int result = 0;
    for (int i = 0; i < count; i += Long.BYTES) {
      result |= zeroLanes((long) LONG_LE.get(entries, i) & absent) << i;
    }
    return result & live(count);
  }

  /**
   * {@link #subsetWords} with the gather the engine's byte lanes use, for the question of its cost.
   */
  static int subsetWordsCompress(final byte[] entries, final int count, final byte key) {
    final long absent = (~key & 0xFFL) * REPEAT_BYTE;
    int result = 0;
    for (int i = 0; i < count; i += Long.BYTES) {
      result |= zeroLanesCompress((long) LONG_LE.get(entries, i) & absent) << i;
    }
    return result & live(count);
  }

  static int subset128(final byte[] entries, final int count, final byte key) {
    final ByteVector search = ByteVector.broadcast(B128, key);
    int result = 0;
    for (int i = 0; i < count; i += 16) {
      final ByteVector block = ByteVector.fromArray(B128, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int subset256(final byte[] entries, final int count, final byte key) {
    final ByteVector block = ByteVector.fromArray(B256, entries, 0);
    return (int) ByteVector.broadcast(B256, key).and(block).compare(VectorOperators.EQ, block).toLong() & live(count);
  }

  // ----- subset, shorts -----

  static int subsetScalar(final short[] entries, final int count, final short key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int subsetBranchless(final short[] entries, final int count, final short key) {
    final int absent = ~key & 0xFFFF;
    int result = 0;
    for (int i = 0; i < count; i++) {
      result |= ((entries[i] & absent) - 1 >>> 31) << i;
    }
    return result;
  }

  static int subset128(final short[] entries, final int count, final short key) {
    final ShortVector search = ShortVector.broadcast(S128, key);
    int result = 0;
    for (int i = 0; i < count; i += 8) {
      final ShortVector block = ShortVector.fromArray(S128, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int subset256(final short[] entries, final int count, final short key) {
    final ShortVector search = ShortVector.broadcast(S256, key);
    int result = 0;
    for (int i = 0; i < count; i += 16) {
      final ShortVector block = ShortVector.fromArray(S256, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  // ----- subset, ints -----

  static int subsetScalar(final int[] entries, final int count, final int key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if ((key & entries[i]) == entries[i]) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int subsetBranchless(final int[] entries, final int count, final int key) {
    final int absent = ~key;
    int result = 0;
    for (int i = 0; i < count; i++) {
      final int missing = entries[i] & absent;
      result |= (~(missing | -missing) >>> 31) << i;
    }
    return result;
  }

  static int subset128(final int[] entries, final int count, final int key) {
    final IntVector search = IntVector.broadcast(I128, key);
    int result = 0;
    for (int i = 0; i < count; i += 4) {
      final IntVector block = IntVector.fromArray(I128, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  static int subset256(final int[] entries, final int count, final int key) {
    final IntVector search = IntVector.broadcast(I256, key);
    int result = 0;
    for (int i = 0; i < count; i += 8) {
      final IntVector block = IntVector.fromArray(I256, entries, i);
      result |= (int) search.and(block).compare(VectorOperators.EQ, block).toLong() << i;
    }
    return result & live(count);
  }

  // ----- equality, bytes -----

  static int equalScalar(final byte[] entries, final int count, final byte key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if (entries[i] == key) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int equalBranchless(final byte[] entries, final int count, final byte key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      result |= (((entries[i] ^ key) & 0xFF) - 1 >>> 31) << i;
    }
    return result;
  }

  static int equalWords(final byte[] entries, final int count, final byte key) {
    final long search = (key & 0xFFL) * REPEAT_BYTE;
    int result = 0;
    for (int i = 0; i < count; i += Long.BYTES) {
      result |= zeroLanes((long) LONG_LE.get(entries, i) ^ search) << i;
    }
    return result & live(count);
  }

  static int equal128(final byte[] entries, final int count, final byte key) {
    final ByteVector search = ByteVector.broadcast(B128, key);
    int result = 0;
    for (int i = 0; i < count; i += 16) {
      result |= (int) ByteVector.fromArray(B128, entries, i).compare(VectorOperators.EQ, search).toLong() << i;
    }
    return result & live(count);
  }

  static int equal256(final byte[] entries, final int count, final byte key) {
    return (int) ByteVector.fromArray(B256, entries, 0)
                           .compare(VectorOperators.EQ, ByteVector.broadcast(B256, key))
                           .toLong()
        & live(count);
  }

  // ----- equality, shorts -----

  static int equalScalar(final short[] entries, final int count, final short key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if (entries[i] == key) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int equalBranchless(final short[] entries, final int count, final short key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      result |= (((entries[i] ^ key) & 0xFFFF) - 1 >>> 31) << i;
    }
    return result;
  }

  static int equal128(final short[] entries, final int count, final short key) {
    final ShortVector search = ShortVector.broadcast(S128, key);
    int result = 0;
    for (int i = 0; i < count; i += 8) {
      result |= (int) ShortVector.fromArray(S128, entries, i).compare(VectorOperators.EQ, search).toLong() << i;
    }
    return result & live(count);
  }

  static int equal256(final short[] entries, final int count, final short key) {
    final ShortVector search = ShortVector.broadcast(S256, key);
    int result = 0;
    for (int i = 0; i < count; i += 16) {
      result |= (int) ShortVector.fromArray(S256, entries, i).compare(VectorOperators.EQ, search).toLong() << i;
    }
    return result & live(count);
  }

  // ----- equality, ints -----

  static int equalScalar(final int[] entries, final int count, final int key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      if (entries[i] == key) {
        result |= 1 << i;
      }
    }
    return result;
  }

  static int equalBranchless(final int[] entries, final int count, final int key) {
    int result = 0;
    for (int i = 0; i < count; i++) {
      result |= (int) (((entries[i] ^ key) & 0xFFFFFFFFL) - 1 >>> 63) << i;
    }
    return result;
  }

  static int equal128(final int[] entries, final int count, final int key) {
    final IntVector search = IntVector.broadcast(I128, key);
    int result = 0;
    for (int i = 0; i < count; i += 4) {
      result |= (int) IntVector.fromArray(I128, entries, i).compare(VectorOperators.EQ, search).toLong() << i;
    }
    return result & live(count);
  }

  static int equal256(final int[] entries, final int count, final int key) {
    final IntVector search = IntVector.broadcast(I256, key);
    int result = 0;
    for (int i = 0; i < count; i += 8) {
      result |= (int) IntVector.fromArray(I256, entries, i).compare(VectorOperators.EQ, search).toLong() << i;
    }
    return result & live(count);
  }

  // ----- gather of up to 32 key bytes, folded into one word so nothing is dead -----

  /** Unsigned lane positions of a gather, prepared like a page prepares them. */
  static VectorShuffle<Byte> shuffle256(final byte[] positions) {
    final int[] lanes = new int[B256.length()];
    for (int i = 0; i < positions.length; i++) {
      lanes[i] = positions[i] & 0xFF;
    }
    return VectorShuffle.fromValues(B256, lanes);
  }

  static long gatherScalar(final byte[] key, final byte[] positions) {
    long folded = 0;
    for (int from = 0; from < positions.length; from += Long.BYTES) {
      final int to = Math.min(from + Long.BYTES, positions.length);
      long word = 0;
      for (int i = from; i < to; i++) {
        final int position = positions[i] & 0xFF;
        final int value = position < key.length
            ? key[position] & 0xFF
            : 0;
        word |= (long) value << (7 - (i - from) << 3);
      }
      folded = folded * 31 + word;
    }
    return folded;
  }

  static long gather256(final byte[] key, final byte[] positions, final VectorShuffle<Byte> shuffle) {
    final ByteVector gathered = ByteVector.fromArray(B256, key, 0).rearrange(shuffle);
    long folded = 0;
    for (int from = 0; from < positions.length; from += Long.BYTES) {
      folded = folded * 31 + (lane(gathered, from) << 56 | lane(gathered, from + 1) << 48
          | lane(gathered, from + 2) << 40 | lane(gathered, from + 3) << 32 | lane(gathered, from + 4) << 24
          | lane(gathered, from + 5) << 16 | lane(gathered, from + 6) << 8 | lane(gathered, from + 7));
    }
    return folded;
  }

  private static long lane(final ByteVector vector, final int index) {
    return vector.lane(index) & 0xFFL;
  }

  /** One bit per zero byte, exactly: no carry crosses a lane. */
  private static int zeroLanes(final long word) {
    final long high = ~((word & LOW_BITS) + LOW_BITS | word) & HIGH_BITS;
    return (int) ((high >>> 7) * LANES_TO_TOP_BYTE >>> 56);
  }

  private static int zeroLanesCompress(final long word) {
    final long high = ~((word & LOW_BITS) + LOW_BITS | word) & HIGH_BITS;
    return (int) Long.compress(high, HIGH_BITS);
  }
}
