/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import java.util.List;
import java.util.ArrayList;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.JsonTestHelper;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.node.PooledBytesOut;
import io.sirix.node.PooledGrowingSegment;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Wire and ownership coverage of the HOT-leaf write path over a reused sink. */
final class HOTLeafPageNativeWireTest {

  private static final int SERIALIZATION_CAPACITY =
      HOTLeafPage.DEFAULT_SIZE + HOTLeafPage.MAX_ENTRIES * Integer.BYTES + 1_024;

  @BeforeAll
  static void initializeAllocator() {
    Allocators.getInstance().init(1L * 1_024 * 1_024 * 1_024);
  }

  @Test
  void aReusedSinkKeepsNothingOfTheLeafBefore() {
    final ResourceConfiguration config = fullConfig("hot-leaf-native-wire");
    final HOTLeafPage pageA = populatedLeaf(256);
    final HOTLeafPage pageB = populatedLeaf(17);
    pageA.setCompleteDump(true);

    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(SERIALIZATION_CAPACITY)) {
      final byte[] firstAWire = serialize(config, sink, pageA);
      assertArrayEquals(expectedWire(pageB, 0, 17), serialize(config, sink, pageB));
      final byte[] secondAWire = serialize(config, sink, pageA);

      assertArrayEquals(firstAWire, secondAWire, "A/B/A reuse must not retain page B's bounds or payload");
      assertArrayEquals(expectedWire(pageA, 0, 256), secondAWire);
    } finally {
      pageB.close();
      pageA.close();
    }
  }

  @Test
  void sparsePayloadHoldsTheDirtyEntriesOnly() {
    final ResourceConfiguration config = slidingConfig("hot-leaf-native-sparse-wire");
    final HOTLeafPage baseA = populatedLeaf(64);
    final HOTLeafPage baseB = populatedLeaf(64);
    final HOTLeafPage pageA = baseA.copy();
    final HOTLeafPage pageB = baseB.copy();

    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(SERIALIZATION_CAPACITY)) {
      assertTrue(pageA.put(keyOf(64), valueOf(64)));
      for (int i = 64; i < 96; i++) {
        assertTrue(pageB.put(keyOf(i), valueOf(i)));
      }

      final byte[] firstAWire = serialize(config, sink, pageA);
      assertArrayEquals(expectedWire(pageB, 64, 96), serialize(config, sink, pageB));
      final byte[] secondAWire = serialize(config, sink, pageA);

      assertArrayEquals(firstAWire, secondAWire, "A/B/A reuse must not retain page B's entries");
      assertArrayEquals(expectedWire(pageA, 64, 65), secondAWire);
    } finally {
      pageB.close();
      pageA.close();
      baseB.close();
      baseA.close();
    }
  }

  @Test
  void sideMapAbaRetainsSortedWireAcrossScratchGrowth() throws IOException {
    final ResourceConfiguration config = fullConfig("hot-leaf-native-side-map-wire");
    final HOTLeafPage pageA = populatedLeaf(8);
    final HOTLeafPage pageB = populatedLeaf(8);
    HOTLeafPage coldPage = null;

    addDurableSideReference(pageA, HOTLeafPage.overflowPageRefKey(9L, 31), 31_000L);
    addDurableSideReference(pageA, HOTLeafPage.overflowPageRefKey(-2L, 17), 17_000L);
    addDurableSideReference(pageA, HOTLeafPage.overflowPageRefKey(0L, 0), 7_000L);
    // Reverse insertion order, exercise the large-prefix sort shape from the pinned-spill profile,
    // and cross the scratch's initial 512-key capacity twice.
    for (int subId = 2_047; subId >= 0; subId--) {
      addDurableSideReference(pageB, HOTLeafPage.overflowPageRefKey(7L, subId), 100_000L + subId);
    }

    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(SERIALIZATION_CAPACITY)) {
      final byte[] firstAWire = serialize(config, sink, pageA);
      final byte[] pageBWire = serialize(config, sink, pageB);
      final byte[] secondAWire = serialize(config, sink, pageA);

      assertArrayEquals(expectedWire(pageB, 0, 8), pageBWire,
          "allocation-free large-prefix sort must keep the signed-long wire order");
      assertArrayEquals(firstAWire, secondAWire, "A/B/A scratch reuse must ignore page B's stale sorted-key tail");
      assertArrayEquals(expectedWire(pageA, 0, 8), secondAWire,
          "reusable primitive key scratch must retain deterministic signed-long ordering");

      coldPage = (HOTLeafPage) new PagePersister().deserializePage(config, Bytes.wrapForRead(secondAWire),
          SerializationType.DATA);
      assertEquals(3, coldPage.segmentRefCount());
      assertEquals(31_000L, coldPage.getPageReference(HOTLeafPage.overflowPageRefKey(9L, 31)).getKey());
      assertEquals(17_000L, coldPage.getPageReference(HOTLeafPage.overflowPageRefKey(-2L, 17)).getKey());
      assertEquals(7_000L, coldPage.getPageReference(HOTLeafPage.overflowPageRefKey(0L, 0)).getKey());
    } finally {
      if (coldPage != null) {
        coldPage.close();
      }
      pageB.close();
      pageA.close();
    }
  }

  @Test
  void sideReferencePrefixSortMatchesSignedJdkOrderAndLeavesStaleTailUntouched() {
    final SplittableRandom random = new SplittableRandom(0x5E6D_E17A_11E5L);
    final int[] sizes = {0, 1, 2, 22, 23, 24, 25, 26, 127, 512, 2_048, 4_097};
    for (final int size : sizes) {
      final long[] randomValues = new long[size];
      for (int index = 0; index < size; index++) {
        randomValues[index] = random.nextLong();
      }
      assertPrefixSortMatchesJdk("random-" + size, randomValues);

      final long[] sortedValues = randomValues.clone();
      Arrays.sort(sortedValues);
      assertPrefixSortMatchesJdk("sorted-" + size, sortedValues);

      final long[] reverseValues = sortedValues.clone();
      for (int left = 0, right = size - 1; left < right; left++, right--) {
        final long value = reverseValues[left];
        reverseValues[left] = reverseValues[right];
        reverseValues[right] = value;
      }
      assertPrefixSortMatchesJdk("reverse-" + size, reverseValues);

      final long[] equalValues = new long[size];
      Arrays.fill(equalValues, Long.MIN_VALUE);
      assertPrefixSortMatchesJdk("all-equal-" + size, equalValues);

      final long[] duplicateHeavyValues = new long[size];
      final long[] duplicatePalette = {Long.MIN_VALUE, -1L, 0L, 0L, 1L, Long.MAX_VALUE};
      for (int index = 0; index < size; index++) {
        duplicateHeavyValues[index] = duplicatePalette[random.nextInt(duplicatePalette.length)];
      }
      assertPrefixSortMatchesJdk("duplicate-heavy-" + size, duplicateHeavyValues);
    }

    assertPrefixSortMatchesJdk("signed-extremes",
        new long[] {Long.MAX_VALUE, Long.MIN_VALUE, 0L, -1L, 1L, Long.MIN_VALUE, Long.MAX_VALUE});
  }

  @Test
  void warmPooledSerializationOwnsBytesThatColdReadAfterSourceReuse() throws IOException {
    final ResourceConfiguration config = fullConfig("hot-leaf-native-cold-read");
    final HOTLeafPage page = populatedLeaf(256);
    final byte[] pooledBacking = new byte[SERIALIZATION_CAPACITY];
    final PooledGrowingSegment pooledSegment = new PooledGrowingSegment(MemorySegment.ofArray(pooledBacking));
    final PooledBytesOut sink = new PooledBytesOut(pooledSegment);
    HOTLeafPage coldPage = null;

    try {
      PageKind.HOT_LEAF_PAGE.serializePage(config, sink, page, SerializationType.DATA);
      final byte[] firstWire = sink.toByteArray();

      // The second pass reuses the already-sized sink: this is the recurring pinned-spill shape.
      sink.clear();
      PageKind.HOT_LEAF_PAGE.serializePage(config, sink, page, SerializationType.DATA);
      assertEquals(firstWire.length, sink.position());

      // writeSegment is a synchronous copy, not an ownership hand-off. Reusing both source and sink
      // storage after detaching the persisted bytes must not affect a cold decode.
      page.slots().asSlice(0L, page.getUsedSlotsSize()).fill((byte) 0xA5);
      final byte[] persistedWire = sink.toByteArray();
      assertArrayEquals(firstWire, persistedWire);
      pooledSegment.reset();
      MemorySegment.ofArray(pooledBacking).fill((byte) 0xCC);

      coldPage = (HOTLeafPage) new PagePersister().deserializePage(config, Bytes.wrapForRead(persistedWire),
          SerializationType.DATA);
      assertEquals(256, coldPage.getEntryCount());
      assertEquals(page.getPageKey(), coldPage.getPageKey());
      assertEquals(page.getRevision(), coldPage.getRevision());
      assertEquals(page.getIndexType(), coldPage.getIndexType());
      for (int i = 0; i < 256; i++) {
        final int entryIndex = coldPage.findEntry(keyOf(i));
        assertTrue(entryIndex >= 0, "missing cold-read key " + i);
        assertArrayEquals(valueOf(i), coldPage.getValue(entryIndex), "cold-read value mismatch for key " + i);
      }
    } finally {
      if (coldPage != null) {
        coldPage.close();
      }
      page.close();
    }
  }

  @Test
  void aLeafReadsBackAtEveryAlignment() throws IOException {
    final ResourceConfiguration config = fullConfig("hot-leaf-bulk-offsets");
    for (final int count : new int[] {0, 1, HOTLeafPage.MAX_ENTRIES - 1, HOTLeafPage.MAX_ENTRIES}) {
      final HOTLeafPage original = new HOTLeafPage(17L, 23, IndexType.PROJECTION);
      try {
        for (int i = 0; i < count; i++) {
          assertTrue(original.put(keyOf(i), Arrays.copyOf(valueOf(i), 1 + i % 23)));
        }
        original.setCompleteDump(true);
        final byte[] wire = serialize(config, original);
        assertDecodedLeaf(config, original, new ByteArrayBytesIn(wire), wire.length);

        try (Arena arena = Arena.ofConfined()) {
          final MemorySegment nativeWire = arena.allocate(wire.length + 8L);
          for (int shift = 0; shift < 8; shift++) {
            MemorySegment.copy(wire, 0, nativeWire, ValueLayout.JAVA_BYTE, shift, wire.length);
            final MemorySegmentBytesIn source = new MemorySegmentBytesIn(nativeWire.asSlice(0L, shift + wire.length));
            source.position(shift);
            assertDecodedLeaf(config, original, source, shift + wire.length);
          }
        }
      } finally {
        original.close();
      }
    }
  }

  @Test
  void sparseAndFollowingLeafReadTheirOwnBoundedFrames() throws IOException {
    final ResourceConfiguration config = slidingConfig("hot-leaf-sparse-offsets");
    final HOTLeafPage base = populatedLeaf(64);
    final HOTLeafPage changed = base.copy();
    try {
      assertTrue(changed.put(keyOf(64), valueOf(64)));
      assertEquals(1, changed.getDirtyEntryCount());
      final byte[] sparseWire = serialize(config, changed);
      final byte[] nextWire = serialize(config, base);
      final byte[] stream = Arrays.copyOf(sparseWire, sparseWire.length + nextWire.length);
      System.arraycopy(nextWire, 0, stream, sparseWire.length, nextWire.length);
      try (HOTLeafPage sparse = (HOTLeafPage) new PagePersister().deserializePage(config,
          new ByteArrayBytesIn(sparseWire), SerializationType.DATA)) {
        assertEquals(1, sparse.getEntryCount(), "only the changed slot belongs to this fragment");
        assertArrayEquals(keyOf(64), sparse.getKey(0));
        assertArrayEquals(valueOf(64), sparse.getValue(0));
      }
      final MemorySegment bytes = MemorySegment.ofArray(stream);
      try (HOTLeafPage sparse = (HOTLeafPage) new PagePersister().deserializePage(config,
          new MemorySegmentBytesIn(bytes.asSlice(0, sparseWire.length)), SerializationType.DATA)) {
        assertEquals(1, sparse.getEntryCount());
        assertArrayEquals(keyOf(64), sparse.getKey(0));
        assertArrayEquals(valueOf(64), sparse.getValue(0));
      }
      assertDecodedLeaf(config, base, new ByteArrayBytesIn(nextWire), nextWire.length);
      assertDecodedLeaf(config, base, new MemorySegmentBytesIn(bytes.asSlice(sparseWire.length)), nextWire.length);
    } finally {
      changed.close();
      base.close();
    }
  }

  private static void assertDecodedLeaf(final ResourceConfiguration config, final HOTLeafPage original,
      final BytesIn<?> source, final long expectedPosition) throws IOException {
    final HOTLeafPage decoded =
        (HOTLeafPage) new PagePersister().deserializePage(config, source, SerializationType.DATA);
    try {
      assertEquals(expectedPosition, source.position(), "read exactly this image");
      assertEquals(original.getEntryCount(), decoded.getEntryCount());
      assertEquals(original.isCompleteDump(), decoded.isCompleteDump());
      for (int i = 0; i < original.getEntryCount(); i++) {
        assertArrayEquals(original.getKey(i), decoded.getKey(i));
        assertArrayEquals(original.getValue(i), decoded.getValue(i));
      }
    } finally {
      decoded.close();
    }
  }

  private static byte[] serialize(final ResourceConfiguration config, final MemorySegmentBytesOut sink,
      final HOTLeafPage page) {
    sink.clear();
    PageKind.HOT_LEAF_PAGE.serializePage(config, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static byte[] serialize(final ResourceConfiguration config, final HOTLeafPage page) {
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(SERIALIZATION_CAPACITY)) {
      return serialize(config, sink, page);
    }
  }

  /** The image of the entries {@code from} to {@code to} of a page, by the reference codec. */
  private static byte[] expectedWire(final HOTLeafPage page, final int from, final int to) {
    final List<HOTLeafReferenceCodec.Entry> entries = new ArrayList<>();
    for (int i = from; i < to; i++) {
      entries.add(new HOTLeafReferenceCodec.Entry(keyOf(i), valueOf(i)));
    }
    final long[] keys = page.overflowPageRefKeysSorted();
    final long[] pairs = new long[2 * keys.length];
    for (int i = 0; i < keys.length; i++) {
      pairs[2 * i] = keys[i];
      pairs[2 * i + 1] = page.getPageReference(keys[i]).getKey();
    }
    return HOTLeafReferenceCodec.encode(IndexType.PROJECTION, page.getPageKey(), page.getRevision(),
        page.getCommonPrefixLen(), entries, page.isCompleteDump(), pairs, HOTLeafReferenceCodec.KeyForm.CHOSEN);
  }

  private static void addDurableSideReference(final HOTLeafPage page, final long compositeKey, final long durableKey) {
    page.setPageReference(compositeKey, new PageReference().setKey(durableKey));
  }

  private static void assertPrefixSortMatchesJdk(final String shape, final long[] prefix) {
    final long[] staleTail = {0x62A9_9ED7_0B1CL, Long.MIN_VALUE, 17L, Long.MAX_VALUE, -83L};
    final long[] actual = Arrays.copyOf(prefix, prefix.length + staleTail.length);
    System.arraycopy(staleTail, 0, actual, prefix.length, staleTail.length);
    final long[] expected = actual.clone();
    Arrays.sort(expected, 0, prefix.length);

    PageKind.sortHotLeafSideReferenceKeyPrefix(actual, prefix.length);

    assertArrayEquals(expected, actual, shape + " must match signed Arrays.sort prefix order");
    assertArrayEquals(staleTail, Arrays.copyOfRange(actual, prefix.length, actual.length),
        shape + " must not read or overwrite stale serializer scratch tail");
  }

  private static HOTLeafPage populatedLeaf(final int entryCount) {
    final HOTLeafPage page = new HOTLeafPage(17L, 23, IndexType.PROJECTION);
    for (int i = 0; i < entryCount; i++) {
      assertTrue(page.put(keyOf(i), valueOf(i)), "failed to populate key " + i);
    }
    return page;
  }

  private static byte[] keyOf(final int value) {
    return new byte[] {'p', 'r', 'o', 'j', ':', (byte) (value >>> 8), (byte) value};
  }

  private static byte[] valueOf(final int value) {
    final byte[] bytes = new byte[192];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (value * 31 + i * 17);
    }
    return bytes;
  }

  private static ResourceConfiguration fullConfig(final String name) {
    return new ResourceConfiguration.Builder(JsonTestHelper.RESOURCE + '-' + name)
                                                                                  .versioningApproach(
                                                                                      VersioningType.FULL)
                                                                                  .build();
  }

  private static ResourceConfiguration slidingConfig(final String name) {
    return new ResourceConfiguration.Builder(JsonTestHelper.RESOURCE + '-' + name)
                                                                                  .versioningApproach(
                                                                                      VersioningType.SLIDING_SNAPSHOT)
                                                                                  .build();
  }
}
