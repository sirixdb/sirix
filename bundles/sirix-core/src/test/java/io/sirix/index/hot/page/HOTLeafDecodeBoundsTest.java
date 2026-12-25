/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The first change of a stored leaf decodes its slots, and touches nothing behind them. */
final class HOTLeafDecodeBoundsTest {

  private static final byte GUARD = 0x55;

  @Test
  @Verifies("FMT-211")
  void nothingIsWrittenBehindTheSlots() {
    for (int ordinals = 0; ordinals <= 9; ordinals++) {
      for (int tail = 1; tail <= 17; tail++) {
        try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.CAS)) {
          for (int row = 0; row < 5; row++) {
            assertTrue(leaf.put(key(tail, row), posting(ordinals, row)));
          }
          assertDecodes(leaf, ordinals + " ordinals, keys of " + tail + " bytes");
        }
      }
    }
  }

  private static byte[] key(final int length, final int row) {
    final byte[] key = new byte[length];
    key[length - 1] = (byte) (3 * row);
    return key;
  }

  /** The tombstone for a posting without ordinals. */
  private static byte[] posting(final int ordinals, final int row) {
    if (ordinals == 0) {
      return new byte[] {(byte) 0xfe};
    }
    final ByteBuffer posting = ByteBuffer.allocate(2 + ordinals * Long.BYTES).put((byte) 0).put((byte) ordinals);
    for (int i = 0; i < ordinals; i++) {
      posting.putLong(row + 11L * i);
    }
    return posting.array();
  }

  private static void assertDecodes(final HOTLeafPage leaf, final String label) {
    final int count = leaf.getEntryCount();
    final byte[] sections;
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1024)) {
      HOTLeafBodyWriter.prepare(leaf, count, false).write(sink);
      sections = sink.toByteArray();
    }
    final HOTLeafBody body = HOTLeafBody.read(new ByteArrayBytesIn(sections), leaf.getIndexType(), count)
                                        .retainIn(MemorySegment.ofArray(new byte[sections.length + Long.BYTES]));
    final byte[] slots = new byte[HOTLeafPage.DEFAULT_SIZE + Long.BYTES];
    Arrays.fill(slots, GUARD);
    final int used = body.writeOrdinarySlots(new byte[HOTLeafBodyWriter.MAX_SECTION_BYTES + Long.BYTES],
        new long[HOTLeafPage.DEFAULT_SIZE / Long.BYTES], slots, new char[count]);
    assertEquals(leaf.getUsedSlotsSize(), used, label);
    assertArrayEquals(leaf.slots().asSlice(0, used).toArray(ValueLayout.JAVA_BYTE), Arrays.copyOf(slots, used), label);
    for (int i = used; i < slots.length; i++) {
      assertEquals(GUARD, slots[i], label + ", " + (i - used) + " bytes behind the slots");
    }
  }
}
