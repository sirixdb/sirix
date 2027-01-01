/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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

  /**
   * A stored leaf is read in the memory it lies in (FMT-236). Where that memory ends with the last
   * byte of the leaf there are no eight bytes to load at its end, and the last words are read with a
   * check of each byte's place: the postings are the same as with memory behind them.
   */
  @Test
  @Verifies("FMT-236")
  void aBodyAtTheEndOfItsMemoryGivesTheSamePostings() {
    for (int ordinals = 1; ordinals <= 9; ordinals++) {
      for (final int slack : new int[] {0, 1, Long.BYTES - 1, Long.BYTES}) {
        try (HOTLeafPage leaf = leaf(ordinals); Arena arena = Arena.ofConfined()) {
          final HOTLeafBody body = bodyIn(arena, leaf, slack);
          for (int row = 0; row < leaf.getEntryCount(); row++) {
            assertArrayEquals(posting(ordinals, row), body.copyValue(body.valueRef(row)),
                ordinals + " ordinals, row " + row + ", " + slack + " bytes behind the leaf");
          }
        }
      }
    }
  }

  /**
   * The words that are read with such a check are counted where the work counters collect, and a leaf
   * with eight bytes behind it has none: the count is what {@code HOTLookupShapeWorkBudgetTest}
   * bounds at zero for a leaf in its decompressed page.
   */
  @Test
  @Verifies("FMT-236")
  void onlyALeafAtTheEndOfItsMemoryCountsCheckedWordLoads() {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "the HOT work counters must be collecting");
    try (HOTLeafPage leaf = leaf(9); Arena arena = Arena.ofConfined()) {
      final HOTLeafBody atTheEnd = bodyIn(arena, leaf, 0);
      final long before = HOTLeafPage.checkedWordLoads();
      for (int row = 0; row < leaf.getEntryCount(); row++) {
        atTheEnd.copyValue(atTheEnd.valueRef(row));
      }
      assertTrue(HOTLeafPage.checkedWordLoads() > before, "the last words of the leaf are loaded with a check");
    }
  }

  private static HOTLeafPage leaf(final int ordinals) {
    final HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.CAS);
    for (int row = 0; row < 5; row++) {
      assertTrue(leaf.put(key(5, row), posting(ordinals, row)));
    }
    return leaf;
  }

  /** The stored body of the leaf in native memory that ends {@code slack} bytes behind it. */
  private static HOTLeafBody bodyIn(final Arena arena, final HOTLeafPage leaf, final int slack) {
    final int count = leaf.getEntryCount();
    final byte[] sections;
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1024)) {
      HOTLeafBodyWriter.prepare(leaf, count, false).write(sink);
      sections = sink.toByteArray();
    }
    final MemorySegment memory = arena.allocate(sections.length + slack);
    MemorySegment.copy(sections, 0, memory, ValueLayout.JAVA_BYTE, 0, sections.length);
    return HOTLeafBody.read(new MemorySegmentBytesIn(memory), leaf.getIndexType(), count);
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
