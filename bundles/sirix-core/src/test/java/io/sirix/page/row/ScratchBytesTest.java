/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** A thread takes new memory only for a page that is larger than all before, and then seldom again. */
@Verifies("FMT-272")
final class ScratchBytesTest {

  @Test
  void anArrayWithEnoughRoomIsKept() {
    final byte[] bytes = new byte[10];
    assertSame(bytes, ScratchBytes.withRoom(bytes, 9));
    assertSame(bytes, ScratchBytes.withRoom(bytes, 10));
  }

  @Test
  void aNewArrayHasTheContentAndTwiceTheRoom() {
    final byte[] bytes = {1, 2, 3};
    assertArrayEquals(new byte[] {1, 2, 3, 0, 0, 0}, ScratchBytes.withRoom(bytes, 4));
    assertEquals(100, ScratchBytes.withRoom(bytes, 100).length);
  }
}
