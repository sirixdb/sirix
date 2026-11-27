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
    try (HOTLeafPage leaf = new HOTLeafPage(123, 1, IndexType.PROJECTION);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut(64 * 1024)) {
      for (int row = 0; row < keys.length; row++) {
        assertTrue(leaf.put(keys[row], value(row)));
      }
      leaf.setCompleteDump(true);
      new PagePersister().serializePage(CONFIG, out, leaf, SerializationType.DATA);
      return out.toByteArray();
    }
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

  @Test
  void aPackedImageWhoseSmallestKeyIsAllZeroBytesIsSelectedAfterPreparation() throws Exception {
    final byte[][] keys = {{0, 0, 0, 0}, {0, 0, 0, 1}, {0, 0, 0, 2}};
    final HOTProjectionImage image = open(image(keys));
    image.prepareForCache();
    for (int row = 0; row < keys.length; row++) {
      assertArrayEquals(value(row), Objects.requireNonNull(selected(image, keys[row])), "row " + row);
    }
  }

  /**
   * Slot keys are distinct; a packed image whose two slots carry the same key is malformed and must
   * be refused when its directory is derived, not indexed with an ambiguous entry.
   */
  @Test
  void aPackedImageWithTwoEqualSlotKeysIsRefusedWhenItsDirectoryIsPrepared() throws Exception {
    final byte[][] keys = {{11, 12, 13, 1}, {11, 12, 13, 2}};
    final byte[] wire = image(keys);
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
