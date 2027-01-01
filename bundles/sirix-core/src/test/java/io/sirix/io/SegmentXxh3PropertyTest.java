/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.spec.Verifies;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * FMT-202: a page checksum is the unseeded XXH3-64 of the stored bytes, whatever memory holds them.
 * The model is the hash library over an array.
 */
@Verifies("FMT-202")
final class SegmentXxh3PropertyTest {

  private static final LongHashFunction MODEL = LongHashFunction.xx3();

  /**
   * Three blocks of 1,024 bytes, so that every length of a last block and of a last stripe occurs.
   */
  private static final int EVERY_LENGTH_UP_TO = 3 * 1024 + 65;

  @Test
  @DisplayName("every length up to three blocks, at every place in a word")
  void everyLengthHasTheChecksumOfTheFormat() {
    final byte[] bytes = new byte[EVERY_LENGTH_UP_TO + Long.BYTES];
    new Random(0x5e6_e17L).nextBytes(bytes);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment stored = arena.allocateFrom(ValueLayout.JAVA_BYTE, bytes);
      final MemorySegment heap = MemorySegment.ofArray(bytes);
      for (int length = 0; length <= EVERY_LENGTH_UP_TO; length++) {
        final int offset = length % Long.BYTES;
        final long expected = MODEL.hashBytes(bytes, offset, length);
        assertEquals(expected, HashAlgorithm.XXH3.computeHashLong(stored.asSlice(offset, length)), "native " + length);
        assertEquals(expected, HashAlgorithm.XXH3.computeHashLong(heap.asSlice(offset, length)), "heap " + length);
      }
    }
  }

  @Property(tries = 200)
  void pagesOfAnyContentAndLength(@ForAll final long seed, @ForAll @IntRange(max = 200_000) final int length,
      @ForAll @IntRange(max = 7) final int offset, @ForAll final boolean oneByteOnly) {
    final byte[] bytes = new byte[offset + length];
    if (oneByteOnly) {
      // Words of zeros and of ones reach the limits of the 64-bit sums, which random bytes do not.
      Arrays.fill(bytes, (byte) seed);
    } else {
      new Random(seed).nextBytes(bytes);
    }
    final ByteBuffer direct = ByteBuffer.allocateDirect(bytes.length);
    direct.put(bytes).position(offset);

    assertEquals(MODEL.hashBytes(bytes, offset, length), HashAlgorithm.XXH3.computeHashLong(direct));
  }

  @Test
  @DisplayName("an input of the short forms is refused, never hashed as if it had a stripe")
  void theStripedFormRefusesAShortInput() {
    final MemorySegment shortest = MemorySegment.ofArray(new byte[SegmentXxh3.SHORT_INPUT + 1]);
    assertEquals(MODEL.hashBytes(new byte[SegmentXxh3.SHORT_INPUT + 1]), SegmentXxh3.hash(shortest));
    final var asSliceValue = shortest.asSlice(1);
    assertThrows(IllegalArgumentException.class, () -> SegmentXxh3.hash(asSliceValue));
  }
}
