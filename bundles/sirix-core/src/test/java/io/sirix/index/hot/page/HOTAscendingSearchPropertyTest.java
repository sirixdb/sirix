/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A commit walks the entries of a leaf that leaves the versioning window and looks each key up in
 * newer leaves (TXN-313: which entries a fragment stores). The keys ascend, so each search may
 * start where the one before ended. It must find what a search of the whole leaf finds.
 */
@Isolated
@Verifies("TXN-313")
final class HOTAscendingSearchPropertyTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("ascending-search").build();
  private static final byte[] TOMBSTONE = {(byte) 0xFE};
  private static final IndexType[] MERGED =
      {IndexType.PATH, IndexType.NAME, IndexType.CAS, IndexType.VALIDTIME, IndexType.PROJECTION};
  private static final byte[] LIVE = {1, 2, 3};

  @BeforeContainer
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  /** Keys that share prefixes and have different lengths; one can be the start of another. */
  private static byte[] randomKey(final Random random, final int shape) {
    final byte[] key = new byte[shape == 0
        ? Long.BYTES
        : 1 + random.nextInt(12)];
    for (int i = 0; i < key.length; i++) {
      key[i] = (byte) (i < key.length - 2
          ? 0x40
          : random.nextInt(shape == 1
              ? 4
              : 256));
    }
    return key;
  }

  private static HOTLeafPage leaf(final NavigableMap<byte[], byte[]> entries, final boolean stored) throws IOException {
    return leaf(IndexType.PATH, entries, stored);
  }

  private static HOTLeafPage leaf(final IndexType type, final NavigableMap<byte[], byte[]> entries,
      final boolean stored) throws IOException {
    final HOTLeafPage leaf = new HOTLeafPage(7, 1, type);
    entries.forEach((key, value) -> assertTrue(leaf.put(key, value)));
    if (!stored) {
      return leaf;
    }
    try (leaf; BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      new PagePersister().serializePage(CONFIG, sink, leaf, SerializationType.DATA);
      return (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(sink.toByteArray()),
          SerializationType.DATA);
    }
  }

  private static NavigableMap<byte[], byte[]> entries(final Random random, final int count, final int shape) {
    final NavigableMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
    for (int i = 0; i < count; i++) {
      entries.put(randomKey(random, shape), random.nextInt(4) == 0
          ? TOMBSTONE
          : LIVE);
    }
    return entries;
  }

  @Property(tries = 300)
  void aSearchFromAPlaceInFrontOfTheKeyFindsWhatAWholeSearchFinds(@ForAll final long seed,
      @ForAll @IntRange(max = 120) final int count, @ForAll @IntRange(max = 2) final int shape,
      @ForAll final boolean stored) throws IOException {
    final Random random = new Random(seed);
    final NavigableMap<byte[], byte[]> entries = entries(random, count, shape);
    try (HOTLeafPage leaf = leaf(entries, stored)) {
      final NavigableMap<byte[], byte[]> probes = entries(random, 40, shape);
      probes.putAll(entries);
      for (final byte[] probe : probes.keySet()) {
        final int smaller = entries.headMap(probe).size();
        final int expected = entries.containsKey(probe)
            ? smaller
            : -smaller - 1;
        for (int from = 0; from <= smaller; from++) {
          assertEquals(expected, leaf.findEntryFrom(probe, from), "from " + from);
        }
      }
    }
  }

  /**
   * No reference or up to 64, all of them below {@code 1 << bits}: the values a posting index stores.
   */
  private static byte[] references(final Random random, final int bits) {
    // Few are long, so that the entries of all fragments fit one leaf.
    final int count = random.nextInt(random.nextInt(8) == 0
        ? 65
        : 4);
    return NodeReferencesSerializer.serialize(NodeReferences.copyOfSortedUnchecked(
        random.ints(count, 0, 1 << bits).sorted().distinct().asLongStream().toArray()));
  }

  /**
   * A leaf that is rebuilt from fragments holds, for each key, the value of the newest one that has
   * it.
   */
  @Property(tries = 200)
  void aRebuiltLeafHoldsTheNewestValueOfEachKey(@ForAll final long seed,
      @ForAll @IntRange(min = 2, max = 4) final int fragments, @ForAll @IntRange(max = 2) final int shape,
      @ForAll final boolean stored) throws IOException {
    final Random random = new Random(seed);
    for (final IndexType type : MERGED) {
      final NavigableMap<byte[], byte[]> expected = new TreeMap<>(Arrays::compareUnsigned);
      final List<HOTLeafPage> newestFirst = new ArrayList<>();
      try {
        for (int i = 0; i < fragments; i++) {
          final NavigableMap<byte[], byte[]> fragment = entries(random, random.nextInt(80), shape);
          final byte tag = (byte) i;
          final int bits = random.nextInt(17);
          fragment.replaceAll((key, value) -> type == IndexType.CAS || type == IndexType.VALIDTIME
              ? references(random, bits)
              : new byte[] {1, tag, (byte) key.length});
          newestFirst.add(leaf(type, fragment, stored));
          fragment.forEach(expected::putIfAbsent);
        }
        try (HOTLeafPage merged = VersioningType.INCREMENTAL.combineHOTLeafPages(newestFirst, 8, null)) {
          assertEquals(expected.size(), merged.getEntryCount());
          int index = 0;
          for (final Map.Entry<byte[], byte[]> entry : expected.entrySet()) {
            assertArrayEquals(entry.getKey(), merged.getKey(index));
            assertArrayEquals(entry.getValue(), merged.copyStoredValue(index++));
          }
        }
      } finally {
        newestFirst.forEach(HOTLeafPage::close);
      }
    }
  }

  /**
   * What is carried forward: each live entry of the oldest leaf whose key no newer leaf holds. A
   * split may have given some of the keys to another leaf since; those are passed over, and no
   * others.
   */
  @Property(tries = 200)
  void theEntriesOnlyTheOldestLeafHoldsAreCarriedForward(@ForAll final long seed,
      @ForAll @IntRange(min = 1, max = 4) final int fragments, @ForAll @IntRange(max = 2) final int shape,
      @ForAll final boolean stored) throws IOException {
    final Random random = new Random(seed);
    final List<NavigableMap<byte[], byte[]>> newestFirst = new ArrayList<>();
    final NavigableMap<byte[], byte[]> complete = new TreeMap<>(Arrays::compareUnsigned);
    for (int i = 0; i < fragments; i++) {
      final NavigableMap<byte[], byte[]> fragment = entries(random, i == fragments - 1
          ? 80
          : random.nextInt(30), shape);
      newestFirst.add(fragment);
      fragment.forEach(complete::putIfAbsent);
    }
    final int movedOf8 = random.nextInt(8);
    complete.keySet().removeIf(key -> random.nextInt(8) < movedOf8);
    final List<HOTLeafPage> pages = new ArrayList<>();
    try (HOTLeafPage current = leaf(complete, false)) {
      for (final NavigableMap<byte[], byte[]> fragment : newestFirst) {
        pages.add(leaf(fragment, stored));
      }
      current.clearDirtyBitmap();
      VersioningType.carryForwardAgingHOTEntries(pages, current);
      int index = 0;
      for (final byte[] key : complete.keySet()) {
        final byte[] oldest = newestFirst.getLast().get(key);
        final boolean carried = oldest != null && !Arrays.equals(oldest, TOMBSTONE)
            && newestFirst.subList(0, fragments - 1).stream().noneMatch(newer -> newer.containsKey(key));
        assertEquals(carried, current.isEntryDirty(index++), "entry " + (index - 1));
      }
      current.clearDirtyBitmap();
      VersioningType.carryForwardDifferentialDelta(pages.getFirst(), current);
      index = 0;
      for (final byte[] key : complete.keySet()) {
        assertEquals(newestFirst.getFirst().containsKey(key), current.isEntryDirty(index++), "entry " + (index - 1));
      }
    } finally {
      pages.forEach(HOTLeafPage::close);
    }
  }

  private static byte[] key(final int row) {
    return ByteBuffer.allocate(Long.BYTES).putLong(0x0102030405060000L + row).array();
  }

  /**
   * Work budget. An entry is compared once in a newer leaf that does not hold its key, and once in
   * the current leaf when it is carried forward: a word of eight bytes each time, not a search of the
   * leaf.
   */
  @Test
  void carryingForwardComparesEachEntryOnceForEachLeaf() throws IOException {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final int rows = 400;
    for (final boolean stored : new boolean[] {false, true}) {
      final NavigableMap<byte[], byte[]> oldest = new TreeMap<>(Arrays::compareUnsigned);
      final NavigableMap<byte[], byte[]> newer = new TreeMap<>(Arrays::compareUnsigned);
      for (int row = 0; row < rows; row++) {
        oldest.put(key(row), LIVE);
        if (row % 10 == 5) {
          newer.put(key(row), LIVE);
        }
      }
      try (HOTLeafPage last = leaf(oldest, stored);
          HOTLeafPage first = leaf(newer, stored);
          HOTLeafPage current = leaf(oldest, false)) {
        current.clearDirtyBitmap();
        final long before = HOTLeafPage.suffixProbeReads();
        VersioningType.carryForwardAgingHOTEntries(List.of(first, last), current);
        final long probes = HOTLeafPage.suffixProbeReads() - before;
        assertEquals(rows - newer.size(), current.getDirtyEntryCount());
        // Behind a key that the newer leaf holds, the current leaf is one entry further: one more.
        assertTrue(probes > 0 && probes <= rows + (rows - newer.size()) + newer.size(),
            probes + " suffixes read for " + rows + " entries");
      }
    }
  }

  /**
   * Work budget: an entry of an older fragment is compared with its two neighbours in the leaf that
   * is rebuilt.
   */
  @Test
  void rebuildingALeafSearchesForNoKey() throws IOException {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final int rows = 400;
    for (final IndexType type : MERGED) {
      for (final boolean stored : new boolean[] {false, true}) {
        final NavigableMap<byte[], byte[]> older = new TreeMap<>(Arrays::compareUnsigned);
        final NavigableMap<byte[], byte[]> newer = new TreeMap<>(Arrays::compareUnsigned);
        for (int row = 0; row < rows; row++) {
          older.put(key(row), LIVE);
          if (row % 10 == 5) {
            newer.put(key(row), LIVE);
          }
        }
        try (HOTLeafPage last = leaf(type, older, stored); HOTLeafPage first = leaf(type, newer, stored)) {
          final long before = HOTLeafPage.suffixProbeReads();
          try (HOTLeafPage merged = VersioningType.INCREMENTAL.combineHOTLeafPages(List.of(first, last), 3, null)) {
            final long probes = HOTLeafPage.suffixProbeReads() - before;
            assertEquals(rows, merged.getEntryCount());
            // The first key of the older fragment may be searched for.
            assertTrue(probes > 0 && probes <= 2 * rows + 8,
                type + ": " + probes + " suffixes read for " + rows + " entries");
          }
        }
      }
    }
  }
}
