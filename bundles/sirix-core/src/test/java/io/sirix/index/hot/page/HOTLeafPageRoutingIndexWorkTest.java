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
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.nio.ByteBuffer;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Work budget of a lookup in a stored leaf, counted by {@link HOTLeafPage#suffixProbeReads()}. Bit
 * columns cost one code comparison per step of a binary search (FMT-234). Suffix bytes of 16 to 32
 * entries are found by the routing index: partial-key equality plus one candidate check, without
 * that search (FMT-236). Each load of a stored candidate and of the fallback search is counted; raw
 * candidate checks do not contribute.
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

  @ParameterizedTest
  @ValueSource(ints = {16, 32})
  @Verifies("FMT-236")
  void aPresentKeyAmongFewSuffixBytesIsFoundByTheRoutingIndexWithoutABinarySearch(final int count) throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (int row = 0; row < count; row++) {
        assertTrue(leaf.put(longKey(row), new byte[] {(byte) row, 1}));
      }
      try (HOTLeafPage packed = (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
          new ByteArrayBytesIn(HOTLeafFrames.write(CONFIG, leaf)), SerializationType.DATA)) {
        for (int row = 0; row < count; row++) {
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

  @ParameterizedTest
  @ValueSource(ints = {16, 32})
  void rawIndexedHitsNeedNoBinarySearchEvenWithLongTails(final int count) {
    assumeTrue(VersioningType.hotMergeDiagEnabled());
    try (Arena arena = Arena.ofConfined();
        HOTLeafPage writer = new HOTLeafPage(1, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0)) {
      final byte[][] keys = new byte[count][];
      final char[] offsets = new char[HOTLeafPage.MAX_ENTRIES];
      for (int row = 0; row < count; row++) {
        keys[row] = ByteBuffer.allocate(16).putInt(row).putLong(0x0123456789ABCDEFL).putInt(row).array();
        assertTrue(writer.put(keys[row], new byte[] {1}));
      }
      // A fragment can retain the page prefix even when its own keys share more bytes.
      // Keep the first count offsets and leave the outlier outside the fragment.
      assertTrue(writer.put(new byte[] {0, 0, 1}, new byte[] {1}));
      assertEquals(2, writer.getCommonPrefixLen());
      for (int row = 0; row < count; row++) {
        offsets[row] = (char) writer.getSlotOffset(row);
      }
      try (HOTLeafPage raw = new HOTLeafPage(1, 1, IndexType.PROJECTION, writer.slots(), null, offsets, count,
          writer.getUsedSlotsSize(), writer.getCommonPrefix(), writer.getCommonPrefixLen())) {
        final long before = HOTLeafPage.suffixProbeReads();
        final long candidates = HOTLeafPage.rawCandidateReads();
        for (int row = 0; row < count; row++) {
          assertEquals(row, raw.findEntry(keys[row]));
        }
        assertEquals(0, HOTLeafPage.suffixProbeReads() - before);
        // The 14-byte suffix takes one word and six residual bytes.
        assertEquals(7L * count, HOTLeafPage.rawCandidateReads() - candidates);
        // A collision after the distinguishing byte must compare the whole word and tail.
        for (int i = Integer.BYTES; i < keys[0].length; i++) {
          final byte[] gap = keys[0].clone();
          gap[i]++;
          assertEquals(-2, raw.findEntry(gap));
        }
        assertTrue(HOTLeafPage.suffixProbeReads() > before, "the gap needs a counted binary search");
      }
    }
  }

  /**
   * The bits that tell the keys apart are held in 8, 16 or 32 bits per entry: each width up to its
   * last bit.
   */
  @ParameterizedTest
  @ValueSource(ints = {5, 8, 9, 16, 17, 31})
  @Verifies("FMT-236")
  void aLeafFindsItsKeysForEveryNumberOfBitsThatTellThemApart(final int bits) {
    // The keys 0..0, 10..0, 110..0 up to 1..1 need each of the bits; further ones fill the leaf up to
    // 16.
    final TreeSet<Integer> values = new TreeSet<>(Integer::compareUnsigned);
    for (int ones = 0; ones <= bits; ones++) {
      values.add((int) (-1L << Integer.SIZE - ones));
    }
    for (int next = 0; values.size() < 16; next++) {
      values.add(next << Integer.SIZE - bits);
    }
    final int[] keys = values.stream().mapToInt(Integer::intValue).toArray();
    try (Arena arena = Arena.ofConfined();
        HOTLeafPage writer = new HOTLeafPage(1, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0)) {
      final char[] offsets = new char[HOTLeafPage.MAX_ENTRIES];
      for (final int key : keys) {
        assertTrue(writer.put(wide(key), new byte[] {1}));
      }
      for (int row = 0; row < keys.length; row++) {
        offsets[row] = (char) writer.getSlotOffset(row);
      }
      try (HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PROJECTION, writer.slots(), null, offsets, keys.length,
          writer.getUsedSlotsSize(), writer.getCommonPrefix(), writer.getCommonPrefixLen())) {
        for (int row = 0; row < keys.length; row++) {
          assertEquals(row, leaf.findEntry(wide(keys[row])), bits + " bits, row " + row);
          final int behind = keys[row] | 1;
          if (!values.contains(behind)) {
            assertEquals(-values.headSet(behind).size() - 1, leaf.findEntry(wide(behind)), "behind row " + row);
          }
        }
      }
    }
  }

  private static byte[] wide(final int key) {
    return ByteBuffer.allocate(Integer.BYTES).putInt(key).array();
  }

  @ParameterizedTest
  @ValueSource(ints = {8, 9, 16})
  void oneLeadingProbeWordServesEverySearchStep(final int suffixLength) {
    assumeTrue(VersioningType.hotMergeDiagEnabled());
    try (HOTLeafPage page = new HOTLeafPage(1, 1, IndexType.NAME)) {
      final byte[] key = new byte[1 + suffixLength];
      key[0] = 42;
      for (int row = 0; row < 32; row++) {
        key[1] = (byte) (2 * row);
        assertTrue(page.put(key, new byte[] {1}));
      }
      assertEquals(1, page.getCommonPrefixLen());
      // Every candidate differs in the first word. The gap requires several probes.
      key[1] = 3;
      final long before = HOTLeafPage.searchKeyWordReads();
      final long stored = HOTLeafPage.suffixProbeReads();
      assertEquals(-3, page.findEntry(key));
      assertTrue(HOTLeafPage.suffixProbeReads() - stored > 1);
      assertEquals(1, HOTLeafPage.searchKeyWordReads() - before);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {9, 15, 16, 17})
  void binarySearchReadsAnEqualLeadingWordOnlyOnce(final int length) {
    assumeTrue(VersioningType.hotMergeDiagEnabled());
    try (HOTLeafPage page = new HOTLeafPage(1, 1, IndexType.NAME)) {
      final byte[] key = ByteBuffer.allocate(length).putLong(Long.MIN_VALUE).array();
      assertTrue(page.put(new byte[] {0}, new byte[] {1}));
      assertTrue(page.put(key, new byte[] {2}));
      assertEquals(0, page.getCommonPrefixLen());
      final long before = HOTLeafPage.suffixProbeReads();
      final long probe = HOTLeafPage.searchKeyWordReads();
      assertEquals(1, page.findEntry(key));
      assertEquals(length / Long.BYTES, HOTLeafPage.searchKeyWordReads() - probe);
      assertEquals(length / Long.BYTES + length % Long.BYTES, HOTLeafPage.suffixProbeReads() - before);
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0xFFL, 0xF000003FL, 0xFF00000000000000L, 0xF00000000000000FL})
  void oneAndTwoRunsNeedNoGeneralCompression(final long mask) {
    assumeTrue(VersioningType.hotMergeDiagEnabled());
    final byte[] probe = ByteBuffer.allocate(8).putLong(-1L).array();
    final long before = HOTIndirectPage.generalCompressions();
    assertEquals((1 << Long.bitCount(mask)) - 1, node(mask).computeDensePartialKey(probe));
    assertEquals(0, HOTIndirectPage.generalCompressions() - before);
    assertEquals(-1, node(0x5555555555555555L).computeDensePartialKey(probe));
    assertEquals(1, HOTIndirectPage.generalCompressions() - before, "32 isolated bits take one general compression");
  }

  private static HOTIndirectPage node(final long mask) {
    return HOTIndirectPage.createSpanNode(1, 1, 0, mask, new int[] {0, 1},
        new PageReference[] {new PageReference(), new PageReference()}, 0);
  }
}
