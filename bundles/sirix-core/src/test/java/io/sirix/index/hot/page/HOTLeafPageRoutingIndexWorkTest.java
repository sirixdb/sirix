/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.HOTLeafPackingPolicy;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Work budget of a packed leaf lookup: a present key is found by the leaf's routing index
 * (partial-key equality plus one candidate check), without the binary search the index exists to
 * avoid. The gated counter {@link HOTLeafPage#suffixProbeReads()} counts each packed candidate load
 * and every fallback search load. Raw candidate checks do not contribute.
 */
@Isolated
final class HOTLeafPageRoutingIndexWorkTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("routing-index-work").build();

  private static byte[] key(final int row) {
    return ByteBuffer.allocate(10).put((byte) 41).put((byte) 42).putLong(0x0102030405060700L + 3L * row).array();
  }

  @ParameterizedTest
  @ValueSource(ints = {16, 32})
  void aPresentKeyOfAPackedLeafIsFoundByTheRoutingIndexWithoutABinarySearch(final int count) throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (int row = 0; row < count; row++) {
        assertTrue(leaf.put(key(row), new byte[] {(byte) row, 1}));
      }
      try (HOTLeafPage packed = (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
          new ByteArrayBytesIn(HOTLeafPackingPolicy.serialize(CONFIG, leaf, HOTLeafPackingPolicy.ALL_MODES)),
          SerializationType.DATA)) {
        for (int row = 0; row < count; row++) {
          final long before = HOTLeafPage.suffixProbeReads();
          final int index = packed.findEntry(key(row));
          assertEquals(1L, HOTLeafPage.suffixProbeReads() - before, "row " + row + ": one candidate check, no search");
          assertEquals(row, packed.getValue(index)[0], "row " + row);
        }
        final long before = HOTLeafPage.suffixProbeReads();
        assertTrue(packed.findEntry(
            ByteBuffer.allocate(10).put((byte) 41).put((byte) 42).putLong(0x0102030405060701L).array()) < 0);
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
