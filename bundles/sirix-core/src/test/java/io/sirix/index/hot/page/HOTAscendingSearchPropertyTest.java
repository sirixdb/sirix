/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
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
import java.util.Random;
import java.util.TreeMap;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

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

  private static HOTLeafPage leaf(final TreeMap<byte[], byte[]> entries, final boolean stored) throws IOException {
    final HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PATH);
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

  private static TreeMap<byte[], byte[]> entries(final Random random, final int count, final int shape) {
    final TreeMap<byte[], byte[]> entries = new TreeMap<>(Arrays::compareUnsigned);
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
    final TreeMap<byte[], byte[]> entries = entries(random, count, shape);
    try (HOTLeafPage leaf = leaf(entries, stored)) {
      final TreeMap<byte[], byte[]> probes = entries(random, 40, shape);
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

  /** What is carried forward: each live entry of the oldest leaf whose key no newer leaf holds. */
  @Property(tries = 200)
  void theEntriesOnlyTheOldestLeafHoldsAreCarriedForward(@ForAll final long seed,
      @ForAll @IntRange(min = 1, max = 4) final int fragments, @ForAll @IntRange(max = 2) final int shape,
      @ForAll final boolean stored) throws IOException {
    final Random random = new Random(seed);
    final List<TreeMap<byte[], byte[]>> newestFirst = new ArrayList<>();
    final TreeMap<byte[], byte[]> complete = new TreeMap<>(Arrays::compareUnsigned);
    for (int i = 0; i < fragments; i++) {
      final TreeMap<byte[], byte[]> fragment = entries(random, i == fragments - 1
          ? 80
          : random.nextInt(30), shape);
      newestFirst.add(fragment);
      fragment.forEach(complete::putIfAbsent);
    }
    final List<HOTLeafPage> pages = new ArrayList<>();
    try (HOTLeafPage current = leaf(complete, false)) {
      for (final TreeMap<byte[], byte[]> fragment : newestFirst) {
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
   * Work budget. An entry is compared once in a newer leaf that does not hold its key, and once in the
   * current leaf when it is carried forward: a word of eight bytes each time, not a search of the leaf.
   */
  @Test
  void carryingForwardComparesEachEntryOnceForEachLeaf() throws IOException {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final int rows = 400;
    for (final boolean stored : new boolean[] {false, true}) {
      final TreeMap<byte[], byte[]> oldest = new TreeMap<>(Arrays::compareUnsigned);
      final TreeMap<byte[], byte[]> newer = new TreeMap<>(Arrays::compareUnsigned);
      for (int row = 0; row < rows; row++) {
        oldest.put(key(row), LIVE);
        if (row % 10 == 5) {
          newer.put(key(row), LIVE);
        }
      }
      try (HOTLeafPage last = leaf(oldest, stored); HOTLeafPage first = leaf(newer, stored);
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
}
