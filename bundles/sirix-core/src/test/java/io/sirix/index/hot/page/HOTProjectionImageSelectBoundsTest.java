/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import java.util.List;
import io.sirix.page.HOTLeafReferenceCodec;
import io.sirix.page.HOTLeafFrames;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.PageHasher;
import io.sirix.page.PageReference;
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
 * FMT-212), so a key is present exactly when it was put, whatever its length relative to that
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
    try (HOTLeafPage leaf = new HOTLeafPage(123, 1, indexType)) {
      for (int row = 0; row < keys.length; row++) {
        assertTrue(leaf.put(keys[row], values[row]));
      }
      leaf.setCompleteDump(true);
      return HOTLeafFrames.write(CONFIG, leaf);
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

  /**
   * Keys of at most eight bytes get word lanes, longer ones do not. The smallest key encodes to zero:
   * an ordered key like any other, not an unordered one.
   */
  @Test
  void aPackedImageWhoseSmallestKeyIsAllZeroBytesIsSelectedAfterPreparation() throws Exception {
    for (final int keyLength : new int[] {4, 9}) {
      final byte[][] keys = new byte[3][keyLength];
      keys[1][keyLength - 1] = 1;
      keys[2][keyLength - 1] = 2;
      final HOTProjectionImage image = open(image(keys));
      final long cold = image.retainedSizeBytes();
      image.prepareForCache();
      assertEquals(keyLength > Long.BYTES
          ? 0
          : 16 + keys.length * 2L * Long.BYTES, image.retainedSizeBytes() - cold, "lanes of " + keyLength);
      for (int row = 0; row < keys.length; row++) {
        assertArrayEquals(value(row), Objects.requireNonNull(selected(image, keys[row])),
            "key length " + keyLength + ", row " + row);
      }
    }
  }

  /**
   * An entry of an empty suffix and an empty value is an entry; the cache is charged for its lanes.
   */
  @Test
  void aSoleSlotWithAnEmptySuffixAndValueKeepsItsWordLanes() throws Exception {
    final byte[][] keys = {{11, 12, 13}};
    final HOTProjectionImage image = open(image(keys, IndexType.PROJECTION, new byte[][] {{}}));
    final long cold = image.retainedSizeBytes();
    assertArrayEquals(new byte[0], Objects.requireNonNull(selected(image, keys[0])), "cold image");
    image.prepareForCache();
    assertEquals(cold + 16 + 2L * Long.BYTES, image.retainedSizeBytes(), "lanes for one slot");
    assertArrayEquals(new byte[0], Objects.requireNonNull(selected(image, keys[0])), "prepared image");
    assertNull(selected(image, new byte[] {11, 12, 13, 1}));
  }

  /** The cache is charged the image and its routing, and the routing only once. */
  @Test
  void aCachedImageIsChargedItsBytes() throws Exception {
    final byte[][] keys = {{11, 12, 13, 1}, {11, 12, 13, 2}};
    final long small = open(image(keys, IndexType.PROJECTION, new byte[][] {{1}, {2}})).retainedSizeBytes();
    final long large =
        open(image(keys, IndexType.PROJECTION, new byte[][] {new byte[801], new byte[1]})).retainedSizeBytes();
    // 800 bytes more, and one byte for the wider ends of the values; allocation rounds to eight.
    assertEquals(800, large - small, Long.BYTES);
    assertTrue(small >= image(keys, IndexType.PROJECTION, new byte[][] {{1}, {2}}).length);
  }

  /**
   * Keys are distinct; an image whose two entries carry the same key is malformed and must be refused
   * when its routing is derived, not indexed with an ambiguous entry.
   */
  @Test
  void aPackedImageWithTwoEqualSlotKeysIsRefusedWhenItsDirectoryIsPrepared() throws Exception {
    final List<HOTLeafReferenceCodec.Entry> entries = List.of(new HOTLeafReferenceCodec.Entry(bytes(11, 1), value(0)),
        new HOTLeafReferenceCodec.Entry(bytes(11, 2), value(1)),
        new HOTLeafReferenceCodec.Entry(bytes(11, 2), value(2)));
    final byte[] wire = HOTLeafReferenceCodec.encode(IndexType.PROJECTION, 7, 3, 1, entries, true, new long[0],
        HOTLeafReferenceCodec.KeyForm.CHOSEN);
    final HOTProjectionImage image = open(wire);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, image::prepareForCache);
    assertTrue(refusal.getMessage().contains("Unordered"), refusal.getMessage());
  }

  private static byte[] bytes(final int... values) {
    final byte[] result = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      result[i] = (byte) values[i];
    }
    return result;
  }
}
