/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * The subset search of {@link SparsePartialKeys} for processors without 256-bit vectors (CONV-310):
 * bit {@code i} of a result is set if every bit of entry {@code i} is set in the key. Byte keys are
 * searched eight at a time in a {@code long}, wider ones in a loop without branches.
 *
 * <p>
 * No form uses the Vector API. A loop over 128-bit vectors is faster once the top compiler tier has
 * compiled it, but until then, and forever in a JVM without that tier, it runs in Java code that
 * allocates for every block; these forms allocate nothing in any tier
 * ({@code HotPartialKeyKernelBenchmark} has them all side by side).
 */
final class NarrowSubsetSearch {
  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long LOW_BITS = 0x7F7F7F7F7F7F7F7FL;
  private static final long HIGH_BITS = 0x8080808080808080L;
  private static final long REPEAT_BYTE = 0x0101010101010101L;
  /** Moves the lowest bit of byte lane {@code i} to bit {@code 56 + i}; no two products meet. */
  private static final long LANES_TO_TOP_BYTE = 0x0102040810204080L;

  private NarrowSubsetSearch() {}

  /**
   * Reads whole words: the storage holds {@link SparsePartialKeys#MAX_ENTRIES} elements whatever
   * {@code count} says, and stale elements past {@code count} are masked out.
   */
  static int search(final byte[] entries, final int count, final byte key) {
    final long absent = (~key & 0xFFL) * REPEAT_BYTE;
    int result = 0;
    for (int i = 0; i < count; i += Long.BYTES) {
      final long missing = (long) LONG_LE.get(entries, i) & absent;
      // The high bit of a lane is set if the lane is zero; no carry crosses a lane (ByteLaneSearch).
      final long zeroLanes = ~((missing & LOW_BITS) + LOW_BITS | missing) & HIGH_BITS;
      result |= (int) ((zeroLanes >>> 7) * LANES_TO_TOP_BYTE >>> 56) << i;
    }
    // A long shift, because count can be 32.
    return result & (int) ((1L << count) - 1);
  }

  static int search(final short[] entries, final int count, final short key) {
    final int absent = ~key & 0xFFFF;
    int result = 0;
    for (int i = 0; i < count; i++) {
      // Only zero borrows from the sign bit: the masked entry is never negative.
      result |= ((entries[i] & absent) - 1 >>> 31) << i;
    }
    return result;
  }

  static int search(final int[] entries, final int count, final int key) {
    final int absent = ~key;
    int result = 0;
    for (int i = 0; i < count; i++) {
      final int missing = entries[i] & absent;
      // The sign bit of (x | -x) is clear for zero only.
      result |= (~(missing | -missing) >>> 31) << i;
    }
    return result;
  }
}
