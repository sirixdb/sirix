/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Lookups of probe keys shorter than eight bytes in an ordinary (mode-zero) leaf follow the leaf's
 * key order: unsigned byte-wise lexicographic order, a proper prefix sorting first
 * ({@link Arrays#compareUnsigned(byte[], byte[])} is the oracle). A present key returns its slot,
 * an absent key {@code -(insertionPoint + 1)}. This holds on a writable leaf and on a compact image
 * whose last slots end within eight bytes of its slot region, and each search step costs one
 * counted suffix load while its word lies inside the region.
 */
@Isolated
final class HOTLeafPageShortSuffixSearchTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("short-suffix-search").build();
  private static final Comparator<byte[]> ORDER = Arrays::compareUnsigned;
  private static final byte[] ALPHABET = {0, 1, 0x7f, (byte) 0x80, (byte) 0xfe, (byte) 0xff};

  /** Mixed key lengths 1 to 14 with an optional common prefix; probes of every length below eight. */
  @Test
  void shortProbesFollowUnsignedLexicographicOrderOnAWritableLeaf() {
    for (final byte[] prefix : new byte[][] {{}, {(byte) 0x80, 3}}) {
      final SplittableRandom random = new SplittableRandom(0x5eed + prefix.length);
      final TreeSet<byte[]> keys = new TreeSet<>(ORDER);
      while (keys.size() < 200) {
        // A key of at least one byte: a leaf holds no empty key, but the prefix alone is a key.
        keys.add(withPrefix(prefix, randomBytes(random, (prefix.length == 0
            ? 1
            : 0) + random.nextInt(12))));
      }
      try (HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PATH)) {
        for (final byte[] key : keys) {
          assertTrue(leaf.put(key, new byte[] {1}));
        }
        assertEquals(prefix.length, leaf.getCommonPrefixLen());
        assertLookups(leaf, new ArrayList<>(keys), probes(prefix, random, keys));
      }
    }
  }

  /**
   * A compact image's slot region ends at its last slot, so the words of the last suffixes would
   * cross it; those steps take the ordinary comparator and give the same answers.
   */
  @Test
  void shortProbesNearTheEndOfACompactImageFollowTheSameOrder() throws Exception {
    final SplittableRandom random = new SplittableRandom(0xc0de);
    final TreeSet<byte[]> keys = new TreeSet<>(ORDER);
    while (keys.size() < 100) {
      keys.add(randomBytes(random, 1 + random.nextInt(7)));
    }
    final byte[] wire;
    try (HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PROJECTION);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut(64 * 1024)) {
      for (final byte[] key : keys) {
        assertTrue(leaf.put(key, new byte[0]));
      }
      leaf.setCompleteDump(true);
      new PagePersister().serializePage(CONFIG, out, leaf, SerializationType.DATA);
      wire = out.toByteArray();
    }
    final ByteArrayBytesIn source = new ByteArrayBytesIn(wire);
    try (HOTLeafPage compact =
        (HOTLeafPage) new PagePersister().deserializeHOTLeafFragment(CONFIG, source, SerializationType.DATA)) {
      assertTrue(compact.isCompactImage());
      assertFalse(compact.hasPackedBody(), "keys of at most eight bytes stay in mode zero (FMT-217)");
      final List<byte[]> sorted = new ArrayList<>(keys);
      final List<byte[]> probes = probes(new byte[0], random, keys);
      // The largest keys sit in the last slots, whose eight-byte words leave the region.
      probes.addAll(sorted.subList(sorted.size() - 4, sorted.size()));
      assertLookups(compact, sorted, probes);
    }
  }

  /**
   * 127 one-byte keys make a perfect search tree, so every correct midpoint search probes the same
   * slots as {@link Arrays#binarySearch(Object[], Object, Comparator)}; with every word inside the
   * writable leaf's region, each probed slot is one suffix load.
   */
  @Test
  void eachSearchStepIsOneSuffixLoad() {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final byte[][] keys = new byte[127][];
    try (HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PATH)) {
      for (int i = 0; i < keys.length; i++) {
        keys[i] = new byte[] {(byte) (2 * i + 1)};
        assertTrue(leaf.put(keys[i], new byte[] {1}));
      }
      for (int probe = 0; probe < 256; probe++) {
        final byte[] key = {(byte) probe};
        final int[] comparisons = new int[1];
        final int expected = Arrays.binarySearch(keys, key, (a, b) -> {
          comparisons[0]++;
          return Arrays.compareUnsigned(a, b);
        });
        final long before = HOTLeafPage.suffixProbeReads();
        assertEquals(expected, leaf.findEntry(key), "slot for " + probe);
        assertEquals(comparisons[0], HOTLeafPage.suffixProbeReads() - before, "loads for " + probe);
      }
    }
  }

  /**
   * A compact image's slot region ends with its last slot, which is a two-byte suffix length, the
   * suffix and a two-byte value length (FMT-211/212). When suffix and value take six bytes together,
   * that slot's suffix word ends exactly at the region's end: it lies inside the region and the step
   * is one counted load. One byte less and the word would cross the end, so the step takes the
   * ordinary comparator, which loads the compared bytes one at a time. 127 keys make a perfect search
   * tree, so the probed slots are the ones {@link Arrays#binarySearch(Object[], Object, Comparator)}
   * compares.
   */
  @Test
  void aSuffixWordEndingAtTheSlotRegionBoundaryIsStillOneLoad() throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    for (final int lastSuffix : new int[] {6, 5}) {
      final byte[][] keys = new byte[127][];
      for (int i = 0; i < keys.length - 1; i++) {
        keys[i] = new byte[] {(byte) (2 * i + 1)};
      }
      final byte[] largest = new byte[lastSuffix];
      Arrays.fill(largest, (byte) 0xff);
      keys[keys.length - 1] = largest;
      final byte[] wire;
      try (HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PROJECTION);
          MemorySegmentBytesOut out = new MemorySegmentBytesOut(64 * 1024)) {
        for (final byte[] key : keys) {
          assertTrue(leaf.put(key, new byte[0]));
        }
        leaf.setCompleteDump(true);
        new PagePersister().serializePage(CONFIG, out, leaf, SerializationType.DATA);
        wire = out.toByteArray();
      }
      try (HOTLeafPage compact = (HOTLeafPage) new PagePersister().deserializeHOTLeafFragment(CONFIG,
          new ByteArrayBytesIn(wire), SerializationType.DATA)) {
        assertTrue(compact.isCompactImage());
        assertFalse(compact.hasPackedBody(), "keys of at most eight bytes stay in mode zero (FMT-217)");
        final int[] comparisons = new int[1];
        final int expected = Arrays.binarySearch(keys, largest, (a, b) -> {
          comparisons[0]++;
          return Arrays.compareUnsigned(a, b);
        });
        final long before = HOTLeafPage.suffixProbeReads();
        assertEquals(expected, compact.findEntry(largest), "slot of the largest key");
        final long loads = HOTLeafPage.suffixProbeReads() - before;
        // Every step but the last reads one word; the last reads one word, or compares the probe's
        // own bytes when its word would leave the region.
        assertEquals(lastSuffix == 6
            ? comparisons[0]
            : comparisons[0] - 1 + lastSuffix, loads, "loads with a " + lastSuffix + "-byte last suffix");
      }
    }
  }

  /** An empty suffix is ordered by length alone; short probes still use one lane per step. */
  @Test
  void aProbeEqualToThePagePrefixKeepsItsWorkContract() {
    assumeTrue(VersioningType.hotMergeDiagEnabled());
    for (final int width : new int[] {1, 7, 8}) {
      final byte[] prefix = new byte[width];
      Arrays.fill(prefix, (byte) 0x81);
      try (HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PATH)) {
        assertTrue(leaf.put(prefix, new byte[] {1}));
        for (int i = 1; i < 127; i++) {
          final byte[] key = Arrays.copyOf(prefix, width + 9);
          key[width] = (byte) i;
          assertTrue(leaf.put(key, new byte[] {1}));
        }
        assertEquals(width, leaf.getCommonPrefixLen());
        final long before = HOTLeafPage.suffixProbeReads();
        assertEquals(0, leaf.findEntry(prefix));
        // The smallest key in a perfect 127-key tree takes seven comparisons. Short probes
        // use seven lanes; an eight-byte probe with no suffix compares only the lengths.
        assertEquals(width < Long.BYTES
            ? 7
            : 0, HOTLeafPage.suffixProbeReads() - before);
      }
    }
  }

  private static void assertLookups(final HOTLeafPage leaf, final List<byte[]> sorted, final List<byte[]> probes) {
    final byte[][] stored = sorted.toArray(new byte[0][]);
    for (int i = 0; i < stored.length; i++) {
      assertEquals(0, Arrays.compare(stored[i], leaf.getKey(i)), "slot " + i + " holds the i-th key");
    }
    for (final byte[] probe : probes) {
      assertTrue(probe.length < Long.BYTES);
      final int expected = Arrays.binarySearch(stored, probe, ORDER);
      assertEquals(expected, leaf.findEntry(probe), "probe " + Arrays.toString(probe));
    }
  }

  /**
   * Every stored key shorter than eight bytes, its proper prefixes and extensions, and random probes.
   */
  private static List<byte[]> probes(final byte[] prefix, final SplittableRandom random, final TreeSet<byte[]> keys) {
    final List<byte[]> probes = new ArrayList<>();
    for (final byte[] key : keys) {
      for (int length = prefix.length; length <= Math.min(key.length + 1, Long.BYTES - 1); length++) {
        final byte[] probe = Arrays.copyOf(key, length);
        if (length > key.length) {
          probe[length - 1] = ALPHABET[random.nextInt(ALPHABET.length)];
        }
        probes.add(probe);
      }
    }
    for (int i = 0; i < 500; i++) {
      probes.add(withPrefix(prefix, randomBytes(random, random.nextInt(Long.BYTES - prefix.length))));
    }
    return probes;
  }

  private static byte[] randomBytes(final SplittableRandom random, final int length) {
    final byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return bytes;
  }

  private static byte[] withPrefix(final byte[] prefix, final byte[] tail) {
    final byte[] key = Arrays.copyOf(prefix, prefix.length + tail.length);
    System.arraycopy(tail, 0, key, prefix.length, tail.length);
    return key;
  }
}
