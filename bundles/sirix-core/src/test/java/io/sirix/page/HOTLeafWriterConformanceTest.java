package io.sirix.page;

import static io.sirix.page.HOTLeafLayoutConformanceTest.bytes;
import static io.sirix.page.HOTLeafLayoutConformanceTest.posting;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.cache.Allocators;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.HOTLeafFrames.Reader;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.page.HOTLeafReferenceCodec.KeyForm;
import io.sirix.spec.Verifies;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** FMT-217: which image the writer chooses, and what it refuses to write. */
final class HOTLeafWriterConformanceTest {
  /** Kind, envelope, page key, revision, index kind, prefix length, count. */
  private static final ResourceConfiguration SPARSE =
      ResourceConfiguration.newBuilder("sparse").versioningApproach(VersioningType.INCREMENTAL).build();
  private static final int FORMS = 15;
  private static final int SUFFIX_BYTES = 0;
  private static final int BIT_COLUMNS = 1;

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  @Test
  @Verifies("FMT-217")
  void bitColumnsAreChosenUnlessSuffixBytesAreSmaller() {
    // Two keys of two bytes: 8 bytes as suffixes, 6 bytes and the codes as bit columns.
    assertEquals(BIT_COLUMNS, keyForm(entries(bytes(0x00, 0x00), bytes(0x0f, 0x0f))), "eight bits are a tie");
    assertEquals(SUFFIX_BYTES, keyForm(entries(bytes(0x00, 0x00), bytes(0x0f, 0x1f))), "nine bits need one byte more");
    assertEquals(BIT_COLUMNS, keyForm(entries(bytes(0x00), bytes(0x01))));
  }

  @Test
  @Verifies("FMT-217")
  void aSuffixOfMoreThanSixtyFourBytesIsStoredAsBytes() {
    for (final int length : new int[] {63, 64, 65}) {
      final List<byte[]> keys = new ArrayList<>();
      for (int i = 0; i < 200; i++) {
        final byte[] key = new byte[length];
        key[0] = (byte) (i & 0x80);
        key[length - 1] = (byte) i;
        keys.add(key);
      }
      assertEquals(length > 64
          ? SUFFIX_BYTES
          : BIT_COLUMNS, keyForm(entries(keys.toArray(byte[][]::new))), "length " + length);
      // One long key decides for the whole leaf.
      keys.add(Arrays.copyOf(bytes(0xff), length));
      keys.set(0, bytes(0));
      assertEquals(length > 64
          ? SUFFIX_BYTES
          : BIT_COLUMNS, keyForm(entries(keys.toArray(byte[][]::new))), "mixed lengths up to " + length);
    }
  }

  @Test
  @Verifies("FMT-217")
  void retiredSlotBytesAreNotWritten() {
    final List<Entry> expected = new ArrayList<>();
    try (HOTLeafPage leaf = new HOTLeafPage(7, 3, IndexType.CAS)) {
      for (int i = 0; i < 120; i++) {
        assertTrue(leaf.put(bytes(9, i, 1), posting(i)));
      }
      for (int i = 0; i < 120; i++) {
        final byte[] value = i % 3 == 0
            ? posting(i, i + 500, i + 900)
            : i % 3 == 1
                ? bytes(0xff, i)
                : posting(i);
        if (i % 3 != 2) {
          assertTrue(leaf.updateValue(i, value));
        }
        expected.add(new Entry(bytes(9, i, 1), value));
      }
      for (int i = 118; i > 0; i -= 11) {
        assertTrue(leaf.deleteAt(i));
        // A deleted key stays as a tombstone, so that it hides the value of an older fragment.
        expected.set(i, new Entry(expected.get(i).key(), bytes(0xfe)));
      }
      leaf.setCompleteDump(true);
      final byte[] slots = leaf.slots().toArray(ValueLayout.JAVA_BYTE);
      final byte[] image = HOTLeafFrames.write(HOTLeafFrames.FULL, leaf);
      assertArrayEquals(HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, leaf.getCommonPrefixLen(), expected, true,
          new long[0], KeyForm.CHOSEN), image);
      assertArrayEquals(slots, leaf.slots().toArray(ValueLayout.JAVA_BYTE), "writing leaves the source as it was");
      HOTLeafFrames.assertReads(leaf, expected, "source");
    }
  }

  @Test
  @Verifies("FMT-217")
  void anUnpackedCopyOfAStoredLeafCanBeChangedAndTheStoredOneStays() throws Exception {
    final List<Entry> before = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      before.add(new Entry(bytes(1, 2 * i), i % 7 == 0
          ? bytes(0xfe)
          : posting(i, 300 + i)));
    }
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 1, before, true, new long[0], KeyForm.CHOSEN);
    final List<Entry> after = new ArrayList<>(before);
    after.set(10, new Entry(before.get(10).key(), posting(65535)));
    after.set(50, new Entry(before.get(50).key(), bytes(0xfe)));
    after.add(0, new Entry(bytes(0, 0), bytes(0xff, 1, 2)));
    after.add(new Entry(bytes(2), posting(4)));
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage stored = reader.read(image)) {
        try (HOTLeafPage copy = stored.copy()) {
          assertTrue(copy.updateValue(10, posting(65535)));
          assertTrue(copy.deleteAt(50));
          assertTrue(copy.put(after.getFirst().key(), after.getFirst().value()));
          assertTrue(copy.put(after.getLast().key(), after.getLast().value()));
          copy.setCompleteDump(true);
          HOTLeafFrames.assertReads(copy, after, reader.name());
          assertArrayEquals(HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, copy.getCommonPrefixLen(), after, true,
              new long[0], KeyForm.CHOSEN), HOTLeafFrames.write(HOTLeafFrames.FULL, copy));
        }
        HOTLeafFrames.assertReads(stored, before, "the stored leaf behind " + reader);
      }
    }
  }

  @Test
  @Verifies("FMT-217")
  void entriesOutOfOrderAreRefused() {
    final byte[] region = concat(slot(bytes(1), 2), slot(bytes(2), 2), slot(bytes(2), 2), slot(bytes(2, 0), 2));
    final byte[] image = HOTLeafFrames.write(HOTLeafFrames.FULL, source(region, region.length, 0, 7, 21));
    assertTrue(image.length > FORMS, "ascending keys are written");
    refuse(region, region.length, 7, 0);
    refuse(region, region.length, 0, 7, 14);
    refuse(region, region.length, 21, 7);
  }

  /** The same for suffixes of more than 64 bytes, which are not compared as words. */
  @Test
  @Verifies("FMT-217")
  void longEntriesOutOfOrderAreRefused() {
    final byte[] key = new byte[70];
    final byte[] next = key.clone();
    next[69] = 1;
    final byte[] region = concat(slot(key, 2), slot(next, 2), slot(next, 2));
    assertTrue(HOTLeafFrames.write(HOTLeafFrames.FULL, source(region, region.length, 0, 76)).length > FORMS);
    refuse(region, region.length, 76, 0);
    refuse(region, region.length, 0, 76, 152);
  }

  @Test
  @Verifies("FMT-217")
  void slotsOutsideTheUsedRegionAreRefused() {
    final byte[] slot = slot(bytes(1, 2, 3), 2);
    assertTrue(HOTLeafFrames.write(HOTLeafFrames.FULL, source(slot, slot.length, 0)).length > FORMS);
    // Not even the key length fits.
    refuse(slot, slot.length, slot.length - 1);
    // The key fills the region, so the value length does not fit.
    refuse(Arrays.copyOf(slot(bytes(1, 2, 3, 4, 5), 0), 7), 7, 0);
    // The value ends one byte behind the region; the region itself has room for the slot's bytes.
    final byte[] behindAGap = concat(new byte[4], slot(bytes(1, 2), 4));
    refuse(behindAGap, behindAGap.length - 1, 4);
    // The region claims more than the memory holds.
    refuse(slot, slot.length + 1, 0);
    // A key length that points far behind the region, from a slot far into it.
    final byte[] far = Arrays.copyOf(slot(bytes(1), 60_000), 60_005);
    far[50_000] = (byte) 0xff;
    far[50_001] = (byte) 0xff;
    refuse(far, far.length, 50_000);
  }

  /** An empty key with an empty value takes the last four bytes of a region. */
  @Test
  @Verifies("FMT-217")
  void theSmallestSlotMayEndTheRegion() {
    final byte[] region = concat(slot(bytes(1), 2), slot(bytes(), 0));
    assertTrue(HOTLeafFrames.write(HOTLeafFrames.FULL, source(region, region.length, 7, 0)).length > FORMS);
  }

  /** The sections of slots that share bytes could be longer than any slot region. */
  @Test
  @Verifies("FMT-217")
  void slotsThatShareBytesAreRefused() {
    final byte[] inner = slot(bytes(2), 2);
    final byte[] region = slot(bytes(1), inner.length);
    System.arraycopy(inner, 0, region, region.length - inner.length, inner.length);
    refuse(region, region.length, 0, region.length - inner.length);
  }

  // ------------------------------------------------------------------ helpers

  private static int keyForm(final List<Entry> entries) {
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.PROJECTION, entries)) {
      final byte[] image = HOTLeafFrames.write(HOTLeafFrames.FULL, leaf);
      assertArrayEquals(HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, leaf.getCommonPrefixLen(), entries,
          true, new long[0], KeyForm.CHOSEN), image);
      return image[FORMS + leaf.getCommonPrefixLen()];
    }
  }

  private static List<Entry> entries(final byte[]... keys) {
    final List<Entry> entries = new ArrayList<>();
    for (final byte[] key : keys) {
      entries.add(new Entry(key, bytes(entries.size())));
    }
    entries.sort((left, right) -> Arrays.compareUnsigned(left.key(), right.key()));
    return entries;
  }

  private static byte[] slot(final byte[] key, final int valueLength) {
    return ByteBuffer.allocate(4 + key.length + valueLength)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .putShort((short) key.length)
                     .put(key)
                     .putShort((short) valueLength)
                     .array();
  }

  private static byte[] concat(final byte[]... parts) {
    final ByteBuffer all = ByteBuffer.allocate(Arrays.stream(parts).mapToInt(part -> part.length).sum());
    for (final byte[] part : parts) {
      all.put(part);
    }
    return all.array();
  }

  /** A NAME leaf over raw slot memory; exactly as long as given, so a missed bound reads past it. */
  private static HOTLeafPage source(final byte[] region, final int used, final int... starts) {
    final char[] offsets = new char[starts.length];
    for (int i = 0; i < starts.length; i++) {
      offsets[i] = (char) starts[i];
    }
    return new HOTLeafPage(7, 3, IndexType.NAME, MemorySegment.ofArray(region), null, offsets, starts.length, used,
        new byte[0], 0, true);
  }

  private static void refuse(final byte[] region, final int used, final int... starts) {
    final HOTLeafPage leaf = source(region, used, starts);
    assertThrows(IllegalStateException.class, () -> HOTLeafFrames.write(HOTLeafFrames.FULL, leaf));
    // The changed entries of a fragment are taken from the region one by one.
    leaf.setCompleteDump(false);
    for (int i = 0; i < starts.length; i++) {
      leaf.markEntryDirty(i);
    }
    assertThrows(IllegalStateException.class, () -> HOTLeafFrames.write(SPARSE, leaf));
  }
}
