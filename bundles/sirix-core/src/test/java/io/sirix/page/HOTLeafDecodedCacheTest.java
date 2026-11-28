package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import java.lang.foreign.Arena;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-211 / S1: cold reads and cache publication restore ordinary decoded slots. */
final class HOTLeafDecodedCacheTest {
  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("decoded-cache").build();

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fullReadRestoresOrdinarySlotsBeforeCachePublication(final boolean nativeInput) throws Exception {
    Allocators.getInstance().init(256L << 20);
    try (HOTLeafPage original = new HOTLeafPage(7, 3, IndexType.PROJECTION);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut()) {
      final byte[] value = new byte[128];
      Arrays.fill(value, (byte) 42);
      for (int row = 0; row < 128; row++) {
        assertTrue(original.put(new byte[] {(byte) row}, value));
      }
      original.setCompleteDump(true);
      original.setPageReference(42, new PageReference().setKey(777));
      new PagePersister().serializePage(CONFIG, out, original, SerializationType.DATA);
      final byte[] wire = out.toByteArray();
      try (Arena arena = Arena.ofConfined(); HOTLeafPage full = (HOTLeafPage) new PagePersister().deserializePage(CONFIG, nativeInput
          ? new MemorySegmentBytesIn(arena.allocateFrom(ValueLayout.JAVA_BYTE, wire))
          : new ByteArrayBytesIn(wire), SerializationType.DATA)) {
        assertDecoded(original, full);
        final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 20);
        final PageReference reference = new PageReference().setKey(7).setDatabaseId(0).setResourceId(0);
        try {
          cache.put(reference, full);
          assertSame(full, cache.get(reference));
          Arrays.fill(wire, (byte) 0xa5);
          assertDecoded(original, full);
        } finally {
          cache.remove(reference);
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void compactFragmentIsDecodedWhenCopiedForCache(final boolean sharedValues) throws Exception {
    Allocators.getInstance().init(256L << 20);
    try (HOTLeafPage original = new HOTLeafPage(7, 3, IndexType.PROJECTION);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut()) {
      for (int row = 0; row < 128; row++) {
        final byte[] value = new byte[128];
        Arrays.fill(value, sharedValues ? (byte) 42 : (byte) row);
        assertTrue(original.put(new byte[] {(byte) row}, value));
      }
      original.setCompleteDump(true);
      original.setPageReference(42, new PageReference().setKey(777));
      new PagePersister().serializePage(CONFIG, out, original, SerializationType.DATA);
      final ByteArrayBytesIn input = new ByteArrayBytesIn(out.toByteArray());
      input.readByte(); // The fragment entry point follows the page-kind byte.
      try (HOTLeafPage compact = PageKind.deserializeHOTLeafFragment(input);
          HOTLeafPage cached = compact.copyForCache()) {
        assertTrue(compact.isCompactImage());
        assertDecoded(original, cached);
      }
    }
  }

  private static void assertDecoded(final HOTLeafPage original, final HOTLeafPage decoded) {
    // Independent ordinary-slot grammar from FMT-211: 2 + 1 + 2 + 128 bytes per row.
    assertEquals(128 * 133, decoded.getUsedSlotsSize());
    assertFalse(decoded.hasPackedBody());
    assertFalse(decoded.isCompactImage());
    assertEquals(3, decoded.getRevision());
    assertTrue(decoded.isCompleteDump());
    assertEquals(777, decoded.getPageReference(42).getKey());
    assertArrayEquals(original.slots().asSlice(0, 128 * 133).toArray(ValueLayout.JAVA_BYTE),
        decoded.slots().asSlice(0, 128 * 133).toArray(ValueLayout.JAVA_BYTE));
    for (int row = 0; row < 128; row++) {
      assertEquals(row, decoded.findEntry(new byte[] {(byte) row}));
      assertArrayEquals(original.copyStoredValue(row), decoded.copyStoredValue(row));
    }
  }
}
