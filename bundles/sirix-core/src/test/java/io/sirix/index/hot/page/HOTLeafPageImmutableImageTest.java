/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.HOTLeafPackingPolicy;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A packed or decoder-only (compact) HOT leaf image is immutable: every mutation must be refused
 * ("mutate a copy") before it changes the image, and a split must refuse an immutable source or
 * target before it moves an entry.
 */
final class HOTLeafPageImmutableImageTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("immutable-images").build();

  private static byte[] key(final int row) {
    return new byte[] {21, 22, 23, (byte) row};
  }

  private static byte[] value(final int row) {
    return new byte[] {(byte) row, 7};
  }

  /** A leaf read back from a frame written under a packing writer policy keeps its packed body. */
  private static HOTLeafPage packed() throws Exception {
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (int row = 0; row < 8; row++) {
        assertTrue(leaf.put(key(row), value(row)));
      }
      return (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
          new ByteArrayBytesIn(HOTLeafPackingPolicy.serialize(CONFIG, leaf, HOTLeafPackingPolicy.ALL_MODES)),
          SerializationType.DATA);
    }
  }

  /** A decoder-only leaf over ordinary slots (u16 LE key length, key, u16 LE value length, value). */
  private static HOTLeafPage compact() {
    // A full-size frame, as a zero-copy view over a stored page would be.
    final ByteBuffer region = ByteBuffer.allocate(HOTLeafPage.DEFAULT_SIZE).order(ByteOrder.LITTLE_ENDIAN);
    final char[] offsets = new char[8];
    for (int row = 0; row < 8; row++) {
      offsets[row] = (char) region.position();
      region.putShort((short) 4).put(key(row)).putShort((short) 2).put(value(row));
    }
    return new HOTLeafPage(9, 1, IndexType.NAME, MemorySegment.ofArray(region.array()), null, offsets, 8,
        8 * (2 + 4 + 2 + 2), new byte[0], 0, true);
  }

  private static List<byte[]> snapshot(final HOTLeafPage leaf) {
    final List<byte[]> content = new ArrayList<>();
    content.add(leaf.getCommonPrefix().clone());
    for (int i = 0; i < leaf.getEntryCount(); i++) {
      content.add(leaf.getKey(i));
      content.add(leaf.getValue(i));
    }
    return content;
  }

  private static void assertRefusedAndUnchanged(final HOTLeafPage leaf, final Executable mutation, final String what) {
    final List<byte[]> before = snapshot(leaf);
    final Throwable refusal = assertThrows(Throwable.class, mutation, what);
    assertTrue(refusal instanceof IllegalStateException || refusal instanceof AssertionError, what + ": " + refusal);
    final List<byte[]> after = snapshot(leaf);
    assertEquals(before.size(), after.size(), what + ": entry count changed");
    for (int i = 0; i < before.size(); i++) {
      assertArrayEquals(before.get(i), after.get(i), what + ": content " + i + " changed");
    }
  }

  private static void assertEveryMutationRefused(final HOTLeafPage image, final String kind) throws Exception {
    assertRefusedAndUnchanged(image, () -> image.put(new byte[] {21, 22, 23, 99}, value(99)), kind + " put");
    assertRefusedAndUnchanged(image, () -> image.put(new byte[] {9}, value(98)), kind + " put shortening the prefix");
    // The first value has two bytes: a longer one is appended, the others would be written over it.
    assertRefusedAndUnchanged(image, () -> image.updateValue(0, new byte[] {1, 2, 3}), kind + " updateValue");
    assertRefusedAndUnchanged(image, () -> image.updateValue(0, new byte[] {1, 2}), kind + " updateValue, same length");
    assertRefusedAndUnchanged(image, () -> image.updateValue(0, new byte[] {1}), kind + " updateValue, shorter");
    assertRefusedAndUnchanged(image, image::recomputePrefixForCombine, kind + " recomputePrefix");
    try (HOTLeafPage target = new HOTLeafPage(10, 1, IndexType.NAME)) {
      assertRefusedAndUnchanged(image, () -> image.splitTo(target), kind + " splitTo from it");
      assertEquals(0, target.getEntryCount(), kind + " splitTo moved entries into the target");
      assertRefusedAndUnchanged(image, () -> image.splitToWithInsert(target, key(50), 4, value(50), 2, null, false),
          kind + " splitToWithInsert");
      assertEquals(0, target.getEntryCount(), kind + " splitToWithInsert moved entries into the target");
    }
    try (HOTLeafPage source = new HOTLeafPage(11, 1, IndexType.NAME)) {
      for (int row = 0; row < 8; row++) {
        assertTrue(source.put(new byte[] {31, (byte) row}, value(row)));
      }
      assertRefusedAndUnchanged(source, () -> source.splitTo(image), kind + " splitTo into it");
      assertRefusedAndUnchanged(source,
          () -> source.splitToWithInsert(image, new byte[] {31, 50}, 2, value(50), 2, null, false),
          kind + " splitToWithInsert into it");
      assertEquals(8, image.getEntryCount(), kind + " target changed");
    }
  }

  @Test
  void aPackedImageRefusesEveryMutation() throws Exception {
    try (HOTLeafPage image = packed()) {
      assertEveryMutationRefused(image, "packed");
    }
  }

  @Test
  void aDecoderOnlyImageRefusesEveryMutation() throws Exception {
    try (HOTLeafPage image = compact()) {
      assertEveryMutationRefused(image, "compact");
    }
  }
}
