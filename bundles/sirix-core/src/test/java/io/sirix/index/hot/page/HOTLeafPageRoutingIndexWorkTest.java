/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.spec.Verifies;
import io.sirix.page.HOTLeafFrames;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Work budget of a lookup in a stored leaf, counted by {@link HOTLeafPage#suffixProbeReads()}. Bit
 * columns cost one code comparison per step of a binary search (FMT-234). Suffix bytes of at most
 * 32 entries are found by the routing index: partial-key equality plus one candidate check, without
 * that search (FMT-236).
 */
@Isolated
final class HOTLeafPageRoutingIndexWorkTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("routing-index-work").build();

  private static byte[] key(final int row) {
    return ByteBuffer.allocate(10).put((byte) 41).put((byte) 42).putLong(0x0102030405060700L + 3L * row).array();
  }

  /** More than 64 bytes behind the common prefix, which bit columns do not hold (FMT-217). */
  private static byte[] longKey(final int row) {
    return ByteBuffer.allocate(80).put(key(row)).array();
  }

  @Test
  @Verifies("FMT-234")
  void bitColumnsCostOneCodeComparisonPerStepOfTheSearch() throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    // 2^k - 1 keys make the search a full tree: every key costs its depth, every absent key k steps.
    for (int steps = 1; steps <= 9; steps++) {
      final int count = (1 << steps) - 1;
      try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
        for (int row = 0; row < count; row++) {
          assertTrue(leaf.put(key(row), new byte[] {(byte) row, 1}));
        }
        try (HOTLeafPage stored = (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
            new ByteArrayBytesIn(HOTLeafFrames.write(CONFIG, leaf)), SerializationType.DATA)) {
          for (int row = 0; row < count; row++) {
            final long before = HOTLeafPage.suffixProbeReads();
            assertEquals(row, stored.findEntry(key(row)));
            assertEquals(steps - Integer.numberOfTrailingZeros(row + 1), HOTLeafPage.suffixProbeReads() - before,
                "row " + row + " of " + count);
          }
          final byte[] absent = key(count / 2);
          absent[absent.length - 1]++;
          final long before = HOTLeafPage.suffixProbeReads();
          assertEquals(-count / 2 - 2, stored.findEntry(absent));
          // The common prefix of a single entry is its whole key, and the probe has another one.
          assertEquals(count == 1
              ? 0
              : steps, HOTLeafPage.suffixProbeReads() - before, "absent key among " + count);
        }
      }
    }
  }

  /**
   * Work budget of reading a leaf from two fragments: a key of the older one is compared with the two
   * entries around the place behind the key before it, and only the first key is searched.
   */
  @Test
  @Verifies("FMT-211")
  void anOlderFragmentIsMergedWithoutASearchPerKey() throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage older = new HOTLeafPage(9, 1, IndexType.PROJECTION);
        HOTLeafPage newer = new HOTLeafPage(9, 2, IndexType.PROJECTION)) {
      for (int row = 0; row < 96; row++) {
        assertTrue(older.put(key(row), new byte[] {(byte) row, 1}));
      }
      for (int row = 0; row < 64; row += 8) {
        assertTrue(newer.put(key(row), new byte[] {(byte) row, 2}));
      }
      assertTrue(newer.fillProjectionEntry(older, 0));
      final long before = HOTLeafPage.suffixProbeReads();
      for (int row = 1; row < 96; row++) {
        assertTrue(newer.fillProjectionEntry(older, row));
      }
      // Up to the last key of the newer fragment two comparisons each, behind it one.
      assertEquals(2 * 56 + 39, HOTLeafPage.suffixProbeReads() - before);
      for (int row = 0; row < 96; row++) {
        assertEquals(row, newer.findEntry(key(row)));
        assertEquals(row < 64 && row % 8 == 0
            ? 2
            : 1, newer.getValue(row)[1]);
      }
    }
  }

  /** What makes reading the chunk number at the end of a key cheap: it is known not to vary. */
  @Test
  @Verifies("FMT-234")
  void theConstantEndOfTheKeysStartsBehindTheLastByteThatDiffers() {
    for (int bit = 0; bit < 80; bit++) {
      final byte[] low = key(1);
      final byte[] high = low.clone();
      low[bit >>> 3] &= (byte) ~(0x80 >>> (bit & 7));
      high[bit >>> 3] |= (byte) (0x80 >>> (bit & 7));
      try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.PROJECTION)) {
        assertTrue(leaf.put(low, new byte[1]));
        assertTrue(leaf.put(high, new byte[1]));
        final byte[] sections;
        try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1024)) {
          HOTLeafBodyWriter.prepare(leaf, 2, false).write(sink);
          sections = sink.toByteArray();
        }
        final HOTLeafBody body = HOTLeafBody.read(new ByteArrayBytesIn(sections), IndexType.PROJECTION, 2);
        assertEquals((bit >>> 3) + 1 - leaf.getCommonPrefixLen(), body.constantFrom(), "bit " + bit);
      }
    }
  }

  @Test
  @Verifies("FMT-236")
  void aPresentKeyAmongFewSuffixBytesIsFoundByTheRoutingIndexWithoutABinarySearch() throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (int row = 0; row < 16; row++) {
        assertTrue(leaf.put(longKey(row), new byte[] {(byte) row, 1}));
      }
      try (HOTLeafPage packed = (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
          new ByteArrayBytesIn(HOTLeafFrames.write(CONFIG, leaf)), SerializationType.DATA)) {
        for (int row = 0; row < 16; row++) {
          final long before = HOTLeafPage.suffixProbeReads();
          final int index = packed.findEntry(longKey(row));
          // A suffix is 71 bytes long: the check of one candidate compares nine words.
          assertEquals(9L, HOTLeafPage.suffixProbeReads() - before, "row " + row + ": one candidate check, no search");
          assertEquals(row, packed.getValue(index)[0], "row " + row);
        }
        final long before = HOTLeafPage.suffixProbeReads();
        final byte[] absent = longKey(3);
        absent[9]++;
        assertTrue(packed.findEntry(absent) < 0);
        assertTrue(HOTLeafPage.suffixProbeReads() - before > 1, "an absent key is placed by the counted search");
      }
    }
  }
}
