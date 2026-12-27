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

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A key copied into a caller's buffer is the stored key, whatever the leaf keeps of it once for
 * all.
 */
final class HOTLeafCopyKeyTest {
  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("copy-key").build();

  /** They share two bytes; the first is all that they share. */
  private static final byte[][] KEYS = {{21, 22}, {21, 22, 23}, {21, 22, 23, 1}, {21, 22, 99, 0, 7}};

  @Test
  void aKeyIsCopiedToTheFrontOfTheBuffer() throws Exception {
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME)) {
      for (final byte[] key : KEYS) {
        assertTrue(leaf.put(key, new byte[] {(byte) 0xEE, key[key.length - 1]}));
      }
      check(leaf);
      final byte[] frame = HOTLeafPackingPolicy.serialize(CONFIG, leaf, HOTLeafPackingPolicy.ALL_MODES);
      try (HOTLeafPage stored = (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(frame),
          SerializationType.DATA)) {
        assertTrue(stored.hasPackedBody());
        check(stored);
      }
    }
  }

  private static void check(final HOTLeafPage leaf) {
    assertEquals(KEYS.length, leaf.getEntryCount());
    for (int index = 0; index < KEYS.length; index++) {
      final byte[] key = KEYS[index];
      final byte[] buffer = new byte[key.length + 2];
      Arrays.fill(buffer, (byte) 77);
      leaf.copyKey(index, buffer);
      assertArrayEquals(key, Arrays.copyOf(buffer, key.length));
      assertEquals(77, buffer[key.length]);
      assertEquals(77, buffer[key.length + 1]);
      final byte[] exact = new byte[key.length];
      leaf.copyKey(index, exact);
      assertArrayEquals(key, exact);
      final int entry = index;
      assertThrows(IndexOutOfBoundsException.class, () -> leaf.copyKey(entry, new byte[key.length - 1]));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> leaf.copyKey(KEYS.length, new byte[8]));
  }
}
