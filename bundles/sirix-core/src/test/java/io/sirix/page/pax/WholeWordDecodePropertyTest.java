/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The bound a loop over packed values checks once (CONV-311, clause 3): every value below it
 * decodes to the bits stored for it, and the bound is the first value whose eight bytes leave the
 * buffer.
 */
@Verifies("CONV-311")
final class WholeWordDecodePropertyTest {

  @Property(tries = 2_000)
  void everyValueBelowTheBoundIsDecodedAndTheBoundIsTheLargest(@ForAll @Size(max = 96) final byte[] payload,
      @ForAll @IntRange(max = 24) final int offset, @ForAll @IntRange(min = 1, max = 56) final int bitWidth) {
    final MemorySegment segment = MemorySegment.ofArray(payload);
    int expected = 0;
    while (offset + (long) expected * bitWidth / 8 + Long.BYTES <= payload.length) {
      expected++;
    }
    assertEquals(expected, BitUnpackSimd.wholeWords(payload.length, offset, bitWidth), "bound");
    for (int i = 0; i < expected; i++) {
      assertEquals(storedBits(payload, offset, bitWidth, i),
          BitUnpackSimd.decodeWhole(segment, offset, bitWidth, BitUnpackSimd.maskFor(bitWidth), i), "value " + i);
    }
  }

  @Example
  void aWidthOneLoadCannotHoldHasNoSuchValue() {
    assertEquals(0, BitUnpackSimd.wholeWords(1_000, 0, 57));
    assertEquals(0, BitUnpackSimd.wholeWords(1_000, 0, 0));
  }

  @Example
  void theBoundOfAHugeBufferStaysAnIndex() {
    assertEquals(Integer.MAX_VALUE, BitUnpackSimd.wholeWords(1L << 40, 0, 1));
  }

  /** The value bit by bit, lowest first. */
  private static long storedBits(final byte[] payload, final int offset, final int bitWidth, final int index) {
    long value = 0L;
    for (int bit = 0; bit < bitWidth; bit++) {
      final long at = (long) index * bitWidth + bit;
      value |= (long) (payload[offset + (int) (at >>> 3)] >>> (int) (at & 7) & 1) << bit;
    }
    return value;
  }
}
