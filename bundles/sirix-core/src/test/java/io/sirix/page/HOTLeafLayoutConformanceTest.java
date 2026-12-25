package io.sirix.page;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.HOTLeafFrames.Reader;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.page.HOTLeafReferenceCodec.KeyForm;
import io.sirix.spec.Verifies;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** FMT-210 and FMT-211: the frozen images of a HOT leaf and every way to damage one. */
final class HOTLeafLayoutConformanceTest {
  private static final HexFormat HEX = HexFormat.of();
  static final byte[] EMPTY = HEX.parseHex("0c000007030000000a000000000000");
  static final byte[] PROJECTION = HEX.parseHex("0c000007030000000a0000020000000101010e012301000200" + "2a33");
  static final byte[] POSTINGS = HEX.parseHex("0c0000070300000006" + "0100aa" + "04000080" + "11" + "01020300000002e5"
      + "0003000500090100fd00009c0403000200ff01");
  static final List<Entry> PROJECTION_ENTRIES =
      List.of(new Entry(bytes(7), bytes(0x2a)), new Entry(bytes(9), bytes(0x33)));
  static final List<Entry> POSTING_ENTRIES =
      List.of(new Entry(bytes(0xaa, 1), posting(5)), new Entry(bytes(0xaa, 1, 0), posting(5, 300)),
          new Entry(bytes(0xaa, 2), bytes(0xfe)), new Entry(bytes(0xaa, 3), bytes(0xff, 1)));

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  static byte[] bytes(final int... values) {
    final byte[] result = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      result[i] = (byte) values[i];
    }
    return result;
  }

  static byte[] posting(final int... ordinals) {
    final byte[] result = new byte[2 + 8 * ordinals.length];
    result[1] = (byte) ordinals.length;
    for (int i = 0; i < ordinals.length; i++) {
      result[8 + 8 * i] = (byte) (ordinals[i] >>> 8);
      result[9 + 8 * i] = (byte) ordinals[i];
    }
    return result;
  }

  @Test
  @Verifies("FMT-211")
  void theFrozenImagesAreWhatTheSpecificationSaysAndWhatTheWriterEmits() {
    assertArrayEquals(EMPTY,
        HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, List.of(), false, new long[0], KeyForm.CHOSEN));
    assertArrayEquals(PROJECTION, HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, PROJECTION_ENTRIES, false,
        new long[0], KeyForm.CHOSEN));
    assertArrayEquals(POSTINGS,
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 1, POSTING_ENTRIES, true, new long[0], KeyForm.CHOSEN));
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.PROJECTION, List.of())) {
      leaf.setCompleteDump(false);
      assertArrayEquals(EMPTY, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf));
    }
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.PROJECTION, PROJECTION_ENTRIES)) {
      leaf.setCompleteDump(false);
      assertArrayEquals(PROJECTION, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf));
    }
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.CAS, POSTING_ENTRIES)) {
      assertArrayEquals(POSTINGS, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf));
    }
  }

  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void everyReaderReadsTheFrozenImages(final Reader reader) throws Exception {
    try (HOTLeafPage leaf = reader.read(EMPTY)) {
      assertEquals(0, leaf.getEntryCount());
      assertFalse(leaf.isCompleteDump());
      assertEquals(-1, leaf.findEntry(bytes(1)));
    }
    try (HOTLeafPage leaf = reader.read(PROJECTION)) {
      HOTLeafFrames.assertReads(leaf, PROJECTION_ENTRIES, "projection");
      assertFalse(leaf.isCompleteDump());
      assertEquals(7, leaf.getPageKey());
      assertEquals(3, leaf.getRevision());
      assertEquals(IndexType.PROJECTION, leaf.getIndexType());
    }
    try (HOTLeafPage leaf = reader.read(POSTINGS)) {
      HOTLeafFrames.assertReads(leaf, POSTING_ENTRIES, "postings");
      assertTrue(leaf.isCompleteDump());
      assertArrayEquals(bytes(0xaa), Arrays.copyOf(leaf.getCommonPrefix(), leaf.getCommonPrefixLen()));
    }
    HOTLeafFrames.assertSelects(PROJECTION, PROJECTION_ENTRIES, HOTLeafFrames.nearMisses(PROJECTION_ENTRIES));
    HOTLeafFrames.assertSelects(EMPTY, List.of(), List.of(bytes(1), bytes()));
  }

  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void everyTruncationAndEveryAddedByteIsRefused(final Reader reader) {
    for (final byte[] image : List.of(EMPTY, PROJECTION, POSTINGS)) {
      for (int length = 1; length < image.length; length++) {
        assertRefused(reader, Arrays.copyOf(image, length), "cut to " + length);
      }
      assertRefused(reader, Arrays.copyOf(image, image.length + 1), "one byte more");
    }
    // From the prefix length on, a missing prefix or entry count is reported as such.
    for (int length = 11; length < 16; length++) {
      final byte[] cut = Arrays.copyOf(POSTINGS, length);
      assertThrows(IllegalStateException.class, () -> reader.read(cut), "cut to " + length);
      final byte[] projection = cut.clone();
      projection[8] = PROJECTION[8]; // the index kind
      assertThrows(IllegalStateException.class, () -> HOTLeafFrames.projectionImage(projection), "cut to " + length);
    }
  }

  @Test
  @Verifies("FMT-210")
  void everyUnassignedFlagIsRefused() {
    for (final byte[] image : List.of(EMPTY, PROJECTION, POSTINGS)) {
      for (int bit = 1; bit < 7; bit++) {
        final byte[] flagged = image.clone();
        flagged[2] |= (byte) (1 << bit);
        for (final Reader reader : Reader.values()) {
          assertRefused(reader, flagged, "flag " + bit);
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // The u16 slot directory and the two body modes of earlier drafts.
      "0c000407030000000a0000020000000c0000000000060001000701002a010009010033",
      "0c000c0307030000000a00000200000008000000000004000107012a01090133"})
  @Verifies("FMT-210")
  void imagesOfEarlierDraftsAreRefused(final String image) {
    for (final Reader reader : Reader.values()) {
      assertRefused(reader, HEX.parseHex(image), "earlier draft");
    }
  }

  @Test
  @Verifies("FMT-233")
  void onlyTheAssignedPairOfIndexKindAndFormsIsRead() {
    final int forms = 15;
    for (int key = 0; key < 16; key++) {
      for (int value = 0; value < 16; value++) {
        if (key == 1 && value == 0) {
          continue;
        }
        final byte[] image = PROJECTION.clone();
        image[forms] = (byte) (value << 4 | key);
        for (final Reader reader : Reader.values()) {
          assertRefused(reader, image, "forms " + key + ", " + value);
        }
      }
    }
    for (final IndexType type : IndexType.values()) {
      final byte[] opaque = PROJECTION.clone();
      opaque[8] = type.getID();
      final byte[] posting = POSTINGS.clone();
      posting[8] = type.getID();
      for (final Reader reader : Reader.values()) {
        if (!type.hasOpaqueValues()) {
          assertRefused(reader, opaque, type + " with opaque bytes");
        }
        if (!HOTLeafReferenceCodec.isPostingKind(type)) {
          assertRefused(reader, posting, type + " with postings");
        }
      }
    }
  }

  @Test
  @Verifies("FMT-211")
  void anEntryCountAboveTheLimitIsRefused() {
    final byte[] image = Arrays.copyOf(PROJECTION, 4096);
    image[12] = 2;
    image[11] = 1;
    for (final Reader reader : Reader.values()) {
      assertRefused(reader, image, "513 entries");
    }
  }

  @Test
  @Verifies("FMT-211")
  void theSideReferenceMapFollowsTheSections() throws Exception {
    final long[] pairs = {-5, 0, 9, 1234567890123L};
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, PROJECTION_ENTRIES, true, pairs, KeyForm.CHOSEN);
    try (HOTLeafPage leaf = HOTLeafFrames.leaf(IndexType.PROJECTION, PROJECTION_ENTRIES)) {
      leaf.setPageReference(9, new PageReference().setKey(1234567890123L));
      leaf.setPageReference(-5, new PageReference().setKey(0));
      assertArrayEquals(image, HOTLeafFrames.write(HOTLeafFrames.FULL, leaf));
    }
    for (final Reader reader : Reader.values()) {
      try (HOTLeafPage leaf = reader.read(image)) {
        HOTLeafFrames.assertReads(leaf, PROJECTION_ENTRIES, "with side references");
        assertEquals(0, leaf.getPageReference(-5).getKey());
        assertEquals(1234567890123L, leaf.getPageReference(9).getKey());
      }
      for (int length = PROJECTION.length; length < image.length; length++) {
        assertRefused(reader, Arrays.copyOf(image, length), "side map cut to " + length);
      }
    }
    assertEquals(1234567890123L, HOTLeafFrames.select(image, bytes(7), 9, true).sideReference().getKey());
    assertEquals(0, HOTLeafFrames.projectionImage(image).select(bytes(7), -5).sideReference().getKey());
  }

  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void aLeafLargerThanTheOrdinarySlotsIsNotCopied(final Reader reader) throws Exception {
    // 512 keys of 64 bytes, but only their last nine bits differ: 40 KB of postings on top do not
    // fit ordinary slots, although the image is small.
    final Entry[] entries = new Entry[512];
    final int[] ordinals = new int[8];
    Arrays.setAll(ordinals, i -> i);
    for (int i = 0; i < entries.length; i++) {
      final byte[] key = new byte[64];
      key[62] = (byte) (i >>> 8);
      key[63] = (byte) i;
      entries[i] = new Entry(key, posting(ordinals));
    }
    final byte[] fits = HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 6, List.of(entries).subList(0, 512), true,
        new long[0], KeyForm.CHOSEN);
    try (HOTLeafPage leaf = reader.read(fits)) {
      assertEquals(512 * (4 + 58 + 66), 65_536);
      try (HOTLeafPage copy = leaf.copyForRead()) {
        HOTLeafFrames.assertReads(copy, List.of(entries), "exactly full");
      }
    }
    // One prefix byte less makes every suffix one byte longer; one byte in one value is enough too.
    final byte[] longerSuffixes =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 5, List.of(entries), true, new long[0], KeyForm.CHOSEN);
    entries[511] = new Entry(entries[511].key(), Arrays.copyOf(new byte[] {1}, 67));
    final byte[] longerValue =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 6, List.of(entries), true, new long[0], KeyForm.CHOSEN);
    for (final byte[] tooLarge : List.of(longerSuffixes, longerValue)) {
      try (HOTLeafPage leaf = reader.read(tooLarge)) {
        assertThrows(IllegalStateException.class, leaf::copyForRead);
      }
    }
  }

  /**
   * Node keys take two bytes of a stored leaf and eight of its slots, so more can be read than
   * changed.
   */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void moreNodeKeysThanFitTheSlotsAreRefusedOnTheFirstChange(final Reader reader) throws Exception {
    final int[] ordinals = new int[64];
    Arrays.setAll(ordinals, i -> 7 * i);
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < 512; i++) {
      entries.add(new Entry(new byte[] {(byte) (i >>> 8), (byte) i}, posting(ordinals)));
    }
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 0, entries, true, new long[0], KeyForm.CHOSEN);
    try (HOTLeafPage leaf = reader.read(image)) {
      assertArrayEquals(posting(ordinals), leaf.getValue(511));
      assertThrows(IllegalStateException.class, leaf::copyForRead);
    }
  }

  /** The largest sections a reader accepts are twice as long as a slot region. */
  @ParameterizedTest
  @EnumSource(Reader.class)
  @Verifies("FMT-211")
  void theLargestSectionsAreRefusedOnTheFirstChange(final Reader reader) throws Exception {
    final Entry[] entries = new Entry[512];
    for (int i = 0; i < entries.length; i++) {
      // 511 lengths of 127 and 128 in turn and one of 383 make 65,535 bytes of keys, and of values.
      final byte[] key = new byte[i == 511
          ? 383
          : 127 + (i & 1)];
      key[0] = (byte) (i >>> 8);
      key[1] = (byte) i;
      entries[i] = new Entry(key, new byte[key.length]);
    }
    assertEquals(65_535, Arrays.stream(entries).mapToInt(entry -> entry.key().length).sum());
    final byte[] image = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 0, List.of(entries), true,
        new long[0], KeyForm.CHOSEN);
    assertTrue(image.length > 2 * HOTLeafPage.DEFAULT_SIZE + 1_000, "sections of " + image.length + " bytes");
    try (HOTLeafPage leaf = reader.read(image)) {
      assertArrayEquals(entries[511].key(), leaf.getKey(511));
      assertThrows(IllegalStateException.class, leaf::copyForRead);
    }
  }

  static void assertRefused(final Reader reader, final byte[] image, final String label) {
    // A refusal is an exception of the reader, never a linkage or memory error.
    assertThrows(Exception.class, () -> {
      try (HOTLeafPage leaf = reader.read(image)) {
        assertEquals(-1, leaf.getEntryCount(), label);
      }
    }, () -> reader + ": " + label);
  }
}
