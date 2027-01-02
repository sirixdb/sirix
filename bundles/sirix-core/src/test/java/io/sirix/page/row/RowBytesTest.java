/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-271: working memory that grows byte by byte is copied a few times and not each time. */
@Verifies("FMT-271")
final class RowBytesTest {

  @Test
  void growingByteByByteCopiesTwentyTimesForAMillion() {
    final RowBytes bytes = new RowBytes(16);
    byte[] last = bytes.bytes;
    int copies = 0;
    for (int size = 0; size < 1 << 20; size++) {
      bytes.reserve(1);
      bytes.append(size, 1);
      if (bytes.bytes != last) {
        last = bytes.bytes;
        copies++;
      }
    }
    assertTrue(copies <= 20, copies + " copies");
    for (int at = 0; at < bytes.size; at++) {
      assertEquals((byte) at, bytes.bytes[at]);
    }
  }

  @Test
  void thereIsRoomForAWordBehindWhatWasReserved() {
    final RowBytes bytes = new RowBytes(8);
    bytes.reserve(1);
    bytes.append(-1, 1);
    bytes.append(-1, 0);
    assertEquals(1, bytes.size);
    bytes.reserve(1_000);
    assertTrue(bytes.bytes.length >= 1 + 1_000 + Long.BYTES);
  }

  /** An encoder keeps its working memory, so what fits takes no new one. */
  @Test
  void whatFitsTakesNoNewMemory() {
    final RowBytes bytes = new RowBytes(64);
    final byte[] first = bytes.bytes;
    bytes.reserve(64 - Long.BYTES);
    assertSame(first, bytes.bytes);
    bytes.reserve(64 - Long.BYTES + 1);
    assertNotSame(first, bytes.bytes);
  }

  @Test
  void textsAreEqualIfEveryByteIs() {
    for (int length = 0; length <= 33; length++) {
      final byte[] twice = new byte[3 + 2 * length];
      for (int at = 0; at < length; at++) {
        twice[1 + at] = twice[2 + length + at] = (byte) (at - 5);
      }
      final MemorySegment texts = MemorySegment.ofArray(twice);
      assertTrue(RowBytes.isEqual(texts, 1, 2L + length, length), "length " + length);
      for (int at = 0; at < length; at++) {
        twice[2 + length + at] ^= 1;
        assertFalse(RowBytes.isEqual(texts, 1, 2L + length, length), "byte " + at + " of " + length);
        twice[2 + length + at] ^= 1;
      }
    }
  }
}
