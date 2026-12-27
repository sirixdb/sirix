/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Work budget of rebuilding a leaf from its fragments: every entry of an older fragment is searched
 * for once in the result, and an entry the result lacks goes to the place that search found. The
 * keys have eight bytes, so one step of the binary search reads one counted suffix.
 */
@Isolated
final class HOTFragmentMergeWorkTest {

  private static final int NEWER = 40;
  private static final int OLDER = 400;

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  private static byte[] key(final int row) {
    return ByteBuffer.allocate(Long.BYTES).putLong(0x0102030405060000L + row).array();
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "NAME", "CAS", "PROJECTION"})
  void everyOlderEntryIsSearchedForOnce(final IndexType type) {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage newer = new HOTLeafPage(7, 2, type); HOTLeafPage older = new HOTLeafPage(7, 1, type)) {
      // Every tenth key is in both fragments, with another value in the newer one.
      for (int row = 0; row < NEWER; row++) {
        assertTrue(newer.put(key(10 * row), new byte[] {1, (byte) row}));
      }
      for (int row = 0; row < OLDER; row++) {
        assertTrue(older.put(key(row), new byte[] {2, (byte) row}));
      }
      int steps = 0;
      for (int entries = NEWER, row = 0; row < OLDER; row++) {
        steps += Integer.SIZE - Integer.numberOfLeadingZeros(entries);
        entries += row % 10 == 0
            ? 0
            : 1;
      }
      final long before = HOTLeafPage.suffixProbeReads();
      try (HOTLeafPage merged = VersioningType.INCREMENTAL.combineHOTLeafPages(List.of(newer, older), 3, null)) {
        final long probes = HOTLeafPage.suffixProbeReads() - before;
        assertTrue(probes > OLDER, "the searches are counted: " + probes);
        assertTrue(probes <= steps, probes + " suffixes read, but one search per entry takes at most " + steps);
        assertEquals(OLDER, merged.getEntryCount());
        for (int row = 0; row < OLDER; row++) {
          assertArrayEquals(key(row), merged.getKey(row));
          assertArrayEquals(row % 10 == 0
              ? new byte[] {1, (byte) (row / 10)}
              : new byte[] {2, (byte) row}, merged.copyStoredValue(row));
        }
      }
    }
  }
}
