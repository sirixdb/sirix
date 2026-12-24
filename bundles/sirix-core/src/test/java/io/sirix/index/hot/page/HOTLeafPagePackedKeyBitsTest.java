/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.page.HOTLeafFrames;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The most significant differing bit between a packed leaf key and a probe of another length.
 * Oracle: the definition, both byte strings compared as if zero-padded to the longer length, bits
 * numbered from the most significant bit of byte 0.
 */
final class HOTLeafPagePackedKeyBitsTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("packed-key-bits").build();

  private static HOTLeafPage packed() throws Exception {
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (int row = 0; row < 8; row++) {
        assertTrue(leaf.put(new byte[] {21, 22, 23, (byte) (row + 1)}, new byte[] {(byte) 0xEE, (byte) row}));
      }
      final byte[] frame = HOTLeafFrames.write(CONFIG, leaf);
      return (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(frame),
          SerializationType.DATA);
    }
  }

  private static int expected(final byte[] key, final byte[] other) {
    for (int i = 0, end = Math.max(key.length, other.length); i < end; i++) {
      final int a = i < key.length
          ? key[i] & 0xFF
          : 0;
      final int b = i < other.length
          ? other[i] & 0xFF
          : 0;
      if (a != b) {
        return i * 8 + Integer.numberOfLeadingZeros(a ^ b) - 24;
      }
    }
    return -1;
  }

  @Test
  void aProbeShorterThanTheKeyComparesAsZeroPadded() throws Exception {
    try (HOTLeafPage leaf = packed()) {
      assertTrue(leaf.hasPackedBody());
      final byte[] probe = {21, 22};
      for (int index = 0; index < leaf.getEntryCount(); index++) {
        assertEquals(expected(leaf.getKey(index), probe), leaf.msdbWith(index, probe, probe.length), "index " + index);
      }
    }
  }

  @Test
  void aProbeLongerThanTheKeyComparesTheKeyAsZeroPadded() throws Exception {
    try (HOTLeafPage leaf = packed()) {
      assertTrue(leaf.hasPackedBody());
      for (int index = 0; index < leaf.getEntryCount(); index++) {
        final byte[] key = leaf.getKey(index);
        final byte[] probe = new byte[key.length + 2];
        System.arraycopy(key, 0, probe, 0, key.length);
        probe[key.length + 1] = 5;
        assertEquals(expected(key, probe), leaf.msdbWith(index, probe, probe.length), "index " + index);
      }
    }
  }

  @Test
  void everyKeyOfAPackedLeafIsFoundAndNoOtherIs() throws Exception {
    try (HOTLeafPage leaf = packed()) {
      assertTrue(leaf.hasPackedBody());
      for (int row = 0; row < 8; row++) {
        final byte[] key = {21, 22, 23, (byte) (row + 1)};
        final int index = leaf.findEntry(key);
        assertTrue(index >= 0, "row " + row);
        assertEquals(row, leaf.getValue(index)[1], "row " + row);
      }
      assertTrue(leaf.findEntry(new byte[] {21, 22, 23, 9}) < 0);
      assertTrue(leaf.findEntry(new byte[] {21, 22, 23, 0}) < 0);
    }
  }

  /** FMT-210/212: all bound comparisons retain unsigned logical ordering in a packed leaf. */
  @Test
  void packedBoundsAndPrefixesMatchUnsignedByteOrder() throws Exception {
    try (HOTLeafPage leaf = packed()) {
      assertTrue(leaf.hasPackedBody());
      for (int row = 0; row < 8; row++) {
        final byte[] key = {21, 22, 23, (byte) (row + 1)};
        for (final byte[] probe : new byte[][] {{21, 22}, key, {21, 22, 23, 0}, {21, 22, 23, 9},
            {21, 22, 23, (byte) 255}, {21, 22, 23, (byte) (row + 1), 0}}) {
          final int expectedBound = Integer.signum(Arrays.compareUnsigned(key, probe));
          assertEquals(expectedBound, Integer.signum(leaf.compareKeyWithBound(row, probe)));
          assertEquals(expectedBound, Integer.signum(leaf.compareKeyWithBound(row, probe, probe.length)));
          assertEquals(
              Integer.signum(
                  Arrays.compareUnsigned(key, 0, Math.min(key.length, probe.length), probe, 0, probe.length)),
              Integer.signum(leaf.compareKeyPrefix(row, probe, probe.length)));
          assertEquals(Integer.signum(Arrays.compareUnsigned(key, 0, key.length - 1, probe, 0, probe.length)),
              Integer.signum(leaf.compareKeyPrefixPart(row, 1, probe, probe.length)));
        }
      }
    }
  }

  /**
   * FMT-235 gives a posting its ordinary length back, and an empty value stays empty, in the same
   * stored CAS leaf. The ordinary posting is tag 00, a count byte and that many big-endian 64-bit
   * chunk ordinals: 2 + 8 x 3 = 26 bytes for three ordinals.
   */
  @Test
  void ordinaryLengthsOfAPostingAndAnEmptyValueInOneStoredLeaf() throws Exception {
    final ByteBuffer posting = ByteBuffer.allocate(26);
    posting.put((byte) 0).put((byte) 3).putLong(4).putLong(9).putLong(17);
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.CAS)) {
      for (int row = 0; row < 6; row++) {
        assertTrue(leaf.put(new byte[] {31, 32, (byte) row}, row == 2
            ? new byte[0]
            : posting.array()));
      }
      final byte[] frame = HOTLeafFrames.write(CONFIG, leaf);
      try (HOTLeafPage packed = (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(frame),
          SerializationType.DATA)) {
        assertTrue(packed.hasPackedBody());
        for (int row = 0; row < 6; row++) {
          final int index = packed.findEntry(new byte[] {31, 32, (byte) row});
          assertTrue(index >= 0, "row " + row);
          assertEquals(row == 2
              ? 0
              : 26, HOTLeafPage.refLength(packed.valueRef(index)), "row " + row);
          assertArrayEquals(row == 2
              ? new byte[0]
              : posting.array(), packed.copyStoredValue(index), "row " + row);
        }
      }
    }
  }
}
