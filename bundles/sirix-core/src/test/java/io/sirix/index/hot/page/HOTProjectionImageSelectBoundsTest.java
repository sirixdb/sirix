/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.PageHasher;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Key selection on a complete projection image at the edges of its common page prefix, on the cold
 * image and after the word directory is prepared for the cache.
 *
 * <p>
 * Oracle: a leaf stores each key as the common page prefix followed by its suffix (FMT-211,
 * FMT-213), so a key is present exactly when it was put, whatever its length relative to that
 * prefix, and the slot keys of a leaf are distinct and in key order.
 */
final class HOTProjectionImageSelectBoundsTest {

  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("projection-select-bounds").verifyChecksumsOnRead(true).build();

  private static byte[] image(final byte[][] keys) throws Exception {
    return image(keys, IndexType.PROJECTION);
  }

  private static byte[] image(final byte[][] keys, final IndexType indexType) throws Exception {
    final byte[][] values = new byte[keys.length][];
    for (int row = 0; row < keys.length; row++) {
      values[row] = value(row);
    }
    return image(keys, indexType, values);
  }

  private static byte[] image(final byte[][] keys, final IndexType indexType, final byte[][] values) throws Exception {
    try (HOTLeafPage leaf = new HOTLeafPage(123, 1, indexType);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut(64 * 1024)) {
      for (int row = 0; row < keys.length; row++) {
        assertTrue(leaf.put(keys[row], values[row]));
      }
      leaf.setCompleteDump(true);
      new PagePersister().serializePage(CONFIG, out, leaf, SerializationType.DATA);
      return out.toByteArray();
    }
  }

  /** The cold charge of an image: the object, its copied frame, and no derived directory. */
  private static long coldCharge(final byte[] wire) {
    return 72 + ((16L + wire.length + 7) & ~7L);
  }

  private static HOTProjectionImage open(final byte[] wire) {
    final PageReference reference = new PageReference().setKey(0);
    reference.setHash(PageHasher.computeLong(wire, CONFIG.hashAlgorithm));
    return HOTProjectionImage.copyVerifiedFrame(ByteBuffer.wrap(wire), reference, CONFIG);
  }

  private static byte[] value(final int row) {
    return new byte[] {(byte) (row + 1), 0x5A};
  }

  private static byte[] selected(final HOTProjectionImage image, final byte[] key) {
    final HOTLeafEntry entry = image.select(key, 0);
    return entry == null
        ? null
        : entry.value();
  }

  @Test
  void aKeyWhoseSuffixMatchesButWhosePrefixDiffersIsNotSelected() throws Exception {
    final byte[][] keys = new byte[16][];
    for (int row = 0; row < keys.length; row++) {
      keys[row] = new byte[] {11, 12, 13, (byte) row};
    }
    final HOTProjectionImage image = open(image(keys));
    final byte[] foreign = {11, 99, 13, 5};
    assertNull(selected(image, foreign), "cold image");
    assertArrayEquals(value(5), Objects.requireNonNull(selected(image, keys[5])));
    image.prepareForCache();
    assertNull(selected(image, foreign), "prepared image");
    assertArrayEquals(value(5), Objects.requireNonNull(selected(image, keys[5])));
  }

  @Test
  void aKeyEqualToTheWholePagePrefixIsSelected() throws Exception {
    // {11, 12, 13} is a key and the common prefix of every key in the leaf.
    final byte[][] keys = {{11, 12, 13}, {11, 12, 13, 1}, {11, 12, 13, 2}, {11, 12, 13, 3}};
    final HOTProjectionImage image = open(image(keys));
    for (int round = 0; round < 2; round++) {
      for (int row = 0; row < keys.length; row++) {
        assertArrayEquals(value(row), Objects.requireNonNull(selected(image, keys[row])),
            "row " + row + " round " + round);
      }
      assertNull(selected(image, new byte[] {11, 12}), "a key shorter than the page prefix");
      image.prepareForCache();
    }
  }

  /**
   * Four-byte keys stay in mode zero (FMT-217) and get word lanes; nine-byte keys pack and do not. A
   * packed frame of four-byte keys, as another writer may emit it, gets the lanes as well, and its
   * smallest key encodes to zero: an ordered key like any other, not an unordered slot.
   */
  @Test
  void aPackedImageWhoseSmallestKeyIsAllZeroBytesIsSelectedAfterPreparation() throws Exception {
    for (final int keyLength : new int[] {4, 9}) {
      final byte[][] keys = new byte[3][keyLength];
      keys[1][keyLength - 1] = 1;
      keys[2][keyLength - 1] = 2;
      final HOTProjectionImage image = open(image(keys));
      image.prepareForCache();
      for (int row = 0; row < keys.length; row++) {
        assertArrayEquals(value(row), Objects.requireNonNull(selected(image, keys[row])),
            "key length " + keyLength + ", row " + row);
      }
    }
    final byte[][] keys = new byte[3][4];
    keys[1][3] = 1;
    keys[2][3] = 2;
    final byte[] wire = image(keys, IndexType.PATH);
    assertEquals(IndexType.PATH.getID(), wire[9]);
    assertTrue((wire[2] & HOTLeafBody.FLAG_BODY_MODE) != 0, "four-byte PATH keys pack");
    wire[9] = IndexType.PROJECTION.getID();
    final HOTProjectionImage packed = open(wire);
    packed.prepareForCache();
    assertEquals(coldCharge(wire) + 128 + 16 + keys.length * 2L * Long.BYTES, packed.retainedSizeBytes(),
        "lanes for a packed image whose smallest key encodes to zero");
    for (int row = 0; row < keys.length; row++) {
      assertArrayEquals(value(row), Objects.requireNonNull(selected(packed, keys[row])), "packed row " + row);
    }
    assertNull(selected(packed, new byte[] {0, 0, 0, 3}));
  }

  /**
   * The smallest well-formed mode-zero slot is four bytes, an empty suffix and an empty value, and
   * the directory places it at the last four bytes of the used region. That slot lies inside the
   * region (FMT-211/212), so its key keeps the word lanes and the cache is charged for them.
   */
  @Test
  void aSoleSlotWithAnEmptySuffixAndValueKeepsItsWordLanes() throws Exception {
    final byte[][] keys = {{11, 12, 13}};
    final byte[] wire = image(keys, IndexType.PROJECTION, new byte[][] {{}});
    final HOTProjectionImage image = open(wire);
    assertEquals(coldCharge(wire), image.retainedSizeBytes());
    assertArrayEquals(new byte[0], Objects.requireNonNull(selected(image, keys[0])), "cold image");
    image.prepareForCache();
    assertEquals(coldCharge(wire) + 16 + 2L * Long.BYTES, image.retainedSizeBytes(), "lanes for one slot");
    assertArrayEquals(new byte[0], Objects.requireNonNull(selected(image, keys[0])), "prepared image");
    assertNull(selected(image, new byte[] {11, 12, 13, 1}));
  }

  /**
   * A word lane holds one eight-byte key (FMT-211), so a mode-zero image whose key is longer keeps
   * the checked selector and is charged for no lanes. Another writer may emit such a frame: this one
   * is a sole-slot leaf whose slot header is rewritten to a six-byte suffix, after which the former
   * value bytes spell that suffix, an empty value and the same used region.
   */
  @Test
  void aModeZeroKeyLongerThanOneWordGetsNoWordLanes() throws Exception {
    final byte[] wire = image(new byte[][] {{11, 12, 13}}, IndexType.PROJECTION, new byte[][] {{1, 2, 3, 4, 0, 0}});
    final int at = indexOf(wire, new byte[] {0, 0, 6, 0, 1, 2, 3, 4, 0, 0});
    assertTrue(at > 0, "mode-zero slot not found");
    wire[at] = 6;
    final byte[] key = {11, 12, 13, 6, 0, 1, 2, 3, 4};
    final HOTProjectionImage image = open(wire);
    for (int round = 0; round < 2; round++) {
      assertArrayEquals(new byte[0], Objects.requireNonNull(selected(image, key)), "round " + round);
      assertNull(selected(image, new byte[] {11, 12, 13, 6, 0, 1, 2, 3, 5}));
      assertEquals(coldCharge(wire), image.retainedSizeBytes(), "no lanes for a nine-byte key");
      image.prepareForCache();
    }
  }

  /**
   * A slot the directory places outside the used region, and a slot whose suffix length reaches past
   * that region, are malformed (FMT-211/212). Deriving the word directory leaves such an image
   * unindexed instead of indexing bytes outside its slots, and the checked selector then refuses the
   * lookup as an invalid slot.
   */
  @Test
  void slotBoundsOutsideTheUsedRegionLeaveTheImageUnindexed() throws Exception {
    // A sole slot of seven used bytes whose directory entry points at the region's end.
    final byte[] soleWire = image(new byte[][] {{11, 12, 13}}, IndexType.PROJECTION, new byte[][] {{1, 2, 3}});
    final int sole = indexOf(soleWire, new byte[] {0, 0, 3, 0, 1, 2, 3});
    assertTrue(sole > 2, "mode-zero slot not found");
    soleWire[sole - 2] = 7;
    final HOTProjectionImage soleImage = open(soleWire);
    soleImage.prepareForCache();
    assertEquals(coldCharge(soleWire), soleImage.retainedSizeBytes(), "no lanes for a slot outside the region");
    assertThrows(IllegalStateException.class, () -> soleImage.select(new byte[] {11, 12, 13}, 0));
    // Two slots of twelve and eight bytes, both headers rewritten to a five-byte suffix: it fits
    // the first slot and reaches one byte past the second.
    final byte[][] keys = {{11, 12, 13, 1}, {11, 12, 13, 2}};
    final byte[] wire =
        image(keys, IndexType.PROJECTION, new byte[][] {{0x11, 0x12, 3, 0, 0x21, 0x22, 0x23}, {0x31, 0x32, 0x33}});
    final int at = indexOf(wire, new byte[] {1, 0, 1, 7, 0, 0x11, 0x12, 3, 0, 0x21, 0x22, 0x23});
    assertTrue(at > 0, "mode-zero slots not found");
    wire[at] = 5;
    wire[at + 12] = 5;
    final HOTProjectionImage image = open(wire);
    image.prepareForCache();
    assertEquals(coldCharge(wire), image.retainedSizeBytes(), "no lanes for a suffix past the region");
    assertThrows(IllegalStateException.class, () -> image.select(keys[1], 0));
  }

  /** FMT-211/212 reader modes are independent of this writer's short-key policy (FMT-217). */
  @Test
  void shortPackedKeysKeepTheirPrefixValuesAndCacheCharge() throws Exception {
    final byte[][] keys = {{(byte) 0x81, 12, 13, 1}, {(byte) 0x81, 12, 13, 2}, {(byte) 0x81, 12, 13, 3}};
    final byte[] wire = image(keys, IndexType.PATH);
    assertEquals(IndexType.PATH.getID(), wire[9]);
    assertTrue((wire[2] & HOTLeafBody.FLAG_BODY_MODE) != 0);
    wire[9] = IndexType.PROJECTION.getID();
    final HOTProjectionImage image = open(wire);
    final long coldCharge = coldCharge(wire) + 128;
    assertEquals(coldCharge, image.retainedSizeBytes());
    for (int round = 0; round < 2; round++) {
      for (int row = 0; row < keys.length; row++) {
        assertArrayEquals(value(row), Objects.requireNonNull(selected(image, keys[row])));
      }
      assertNull(selected(image, new byte[] {(byte) 0x81, 12, 13, 4}));
      image.prepareForCache();
      assertEquals(coldCharge + 16 + keys.length * 2L * Long.BYTES, image.retainedSizeBytes());
    }
  }

  /**
   * Slot keys are distinct; a packed image whose two slots carry the same key is malformed and must
   * be refused when its directory is derived, not indexed with an ambiguous entry.
   */
  @Test
  void aPackedImageWithTwoEqualSlotKeysIsRefusedWhenItsDirectoryIsPrepared() throws Exception {
    // This writer keeps projection keys of at most eight bytes in mode zero (FMT-217), so the packed
    // frame comes from a PATH leaf relabelled as a projection leaf, as another writer may emit it.
    final byte[][] keys = {{11, 12, 13, 1}, {11, 12, 13, 2}};
    final byte[] wire = image(keys, IndexType.PATH);
    // Kind, version, flags, body mode, one-byte page key 123 and the revision precede the index type.
    assertEquals(IndexType.PATH.getID(), wire[9]);
    wire[9] = IndexType.PROJECTION.getID();
    // FMT-212 slot with u8 widths: suffix length, suffix, value length, value. Row 1 is 01 02 02 02 5a;
    // make its suffix 01, the key of row 0 (01 01 02 01 5a).
    final int at = indexOf(wire, new byte[] {1, 2, 2, 2, 0x5A});
    assertTrue(at > 0 && indexOf(wire, new byte[] {1, 1, 2, 1, 0x5A}) > 0, "packed u8-width slots not found");
    wire[at + 1] = 1;
    final HOTProjectionImage image = open(wire);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, image::prepareForCache);
    assertTrue(refusal.getMessage().contains("Unordered"), refusal.getMessage());
  }

  private static int indexOf(final byte[] haystack, final byte[] needle) {
    outer: for (int i = 0; i + needle.length <= haystack.length; i++) {
      for (int j = 0; j < needle.length; j++) {
        if (haystack[i + j] != needle[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }
}
