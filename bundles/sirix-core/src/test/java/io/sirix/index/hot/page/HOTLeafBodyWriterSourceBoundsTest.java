/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-217's writer checks of its source: selected slots and live bytes are checked against the used
 * slot region, and one-byte lengths are preferred wherever all corresponding lengths fit.
 *
 * <p>
 * Source leaves are built from raw slot memory in the ordinary slot form (u16 LE key length, key,
 * u16 LE value length, value), so each case sits exactly at a bound. Every slot memory is exactly
 * as long as the used region, so a writer that ignored a bound would read past the memory rather
 * than past the region.
 */
final class HOTLeafBodyWriterSourceBoundsTest {
  /** Every body-mode bit FMT-210 assigns: the source checks run under any packing policy. */
  private static final int PACKING = HOTLeafBody.KEY_U8 | HOTLeafBody.VALUE_U8 | HOTLeafBody.POSTING_FRAMES;


  private static byte[] slot(final int keyLength, final int valueLength) {
    final ByteBuffer slot = ByteBuffer.allocate(2 + keyLength + 2 + valueLength).order(ByteOrder.LITTLE_ENDIAN);
    slot.putShort((short) keyLength);
    for (int i = 0; i < keyLength; i++) {
      slot.put((byte) (i + 1));
    }
    slot.putShort((short) valueLength);
    for (int i = 0; i < valueLength; i++) {
      slot.put((byte) (0x40 + i));
    }
    return slot.array();
  }

  /** A NAME leaf: no posting frames and no fixed-word projection shortcut. */
  private static HOTLeafPage leaf(final byte[] region, final int used, final int... starts) {
    final char[] offsets = new char[Math.max(1, starts.length)];
    for (int i = 0; i < starts.length; i++) {
      offsets[i] = (char) starts[i];
    }
    return new HOTLeafPage(1, 1, IndexType.NAME, MemorySegment.ofArray(region), null, offsets, starts.length, used,
        new byte[0], 0, true);
  }

  private static byte[] concat(final byte[]... parts) {
    int length = 0;
    for (final byte[] part : parts) {
      length += part.length;
    }
    final byte[] out = new byte[length];
    int at = 0;
    for (final byte[] part : parts) {
      System.arraycopy(part, 0, out, at, part.length);
      at += part.length;
    }
    return out;
  }

  @Test
  void aSourceWhoseUsedRegionFillsItsSlotMemoryIsAccepted() {
    final byte[] region = slot(3, 2);
    final HOTLeafBodyWriter writer = HOTLeafBodyWriter.prepare(leaf(region, region.length, 0), 1, false, PACKING);
    assertTrue(writer.used() > 0);
  }

  @Test
  void anEmptySourceIsAcceptedAndWrittenInModeZero() {
    assertEquals(0, HOTLeafBodyWriter.prepare(leaf(new byte[0], 0), 0, false, PACKING).mode());
  }

  @Test
  void aSlotWhoseLengthFieldsLieBehindTheUsedRegionIsRefused() {
    final byte[] region = slot(3, 2);
    // The slot starts one byte before the end of the region: not even its key length fits.
    assertThrows(IllegalStateException.class,
        () -> HOTLeafBodyWriter.prepare(leaf(region, region.length, region.length - 1), 1, false, PACKING));
  }

  @Test
  void aKeyThatLeavesNoRoomForTheValueLengthIsRefused() {
    // Key length 5 behind a two-byte length field fills a seven-byte region exactly.
    final byte[] region = Arrays.copyOf(slot(5, 0), 7);
    assertThrows(IllegalStateException.class, () -> HOTLeafBodyWriter.prepare(leaf(region, 7, 0), 1, false, PACKING));
  }

  @Test
  void aValueReachingOnePastTheUsedRegionBehindAGapIsRefused() {
    // Four unused bytes, then a slot whose four-byte value has only three bytes left in the region. The
    // slot's own bytes fit the region, so only the value bound catches it.
    final byte[] full = concat(new byte[4], slot(2, 4));
    final byte[] region = Arrays.copyOf(full, full.length - 1);
    assertThrows(IllegalStateException.class,
        () -> HOTLeafBodyWriter.prepare(leaf(region, region.length, 4), 1, false, PACKING));
  }
}
