/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * putRange reports whether the entry was stored: once a leaf holds its maximum of
 * {@link HOTLeafPage#MAX_ENTRIES} entries, a further key is refused with {@code false} (the caller
 * splits), and every key it accepted can be found.
 */
final class HOTLeafPagePutRangeTest {

  @Test
  void putRangeReportsAFullLeafAndEveryAcceptedKeyIsStored() {
    final MemorySegment value = MemorySegment.ofArray(new byte[] {1, 2, 3});
    try (HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.NAME)) {
      int accepted = 0;
      for (int row = 0; row < HOTLeafPage.MAX_ENTRIES + 8; row++) {
        if (leaf.putRange(new byte[] {7, (byte) (row >>> 8), (byte) row}, value, 0, 3)) {
          accepted++;
        }
      }
      assertEquals(HOTLeafPage.MAX_ENTRIES, accepted);
      assertEquals(HOTLeafPage.MAX_ENTRIES, leaf.getEntryCount());
      for (int row = 0; row < HOTLeafPage.MAX_ENTRIES; row++) {
        assertTrue(leaf.findEntry(new byte[] {7, (byte) (row >>> 8), (byte) row}) >= 0, "row " + row);
      }
      assertFalse(leaf.putRange(new byte[] {7, 9, 9}, value, 0, 3));
    }
  }
}
