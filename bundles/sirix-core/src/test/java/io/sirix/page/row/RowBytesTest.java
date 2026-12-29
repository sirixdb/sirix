/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}
