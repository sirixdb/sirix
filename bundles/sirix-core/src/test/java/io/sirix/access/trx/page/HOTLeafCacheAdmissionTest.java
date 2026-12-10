package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.HOTLeafPackingPolicy;
import io.sirix.page.PageReference;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-210: the leaf page cache admits leaves in mode zero. A packed image, as a packing writer
 * policy writes it, is expanded once on its way in and the caller-owned packed page is retired; a
 * mode-zero leaf is admitted as it is, without a copy.
 */
final class HOTLeafCacheAdmissionTest {
  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("cache-admission").build();
  private static final int ENTRIES = 40;

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  @Test
  void aPackedLeafIsExpandedOnceBeforeTheCacheAdmitsIt() throws Exception {
    final HOTLeafPage packed = read(HOTLeafPackingPolicy.ALL_MODES);
    assertTrue(packed.hasPackedBody(), "the fixture is a packed image");
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 20);
    final PageReference key = new PageReference().setKey(4711).setDatabaseId(1).setResourceId(2);
    final PageReference handoff = new PageReference();

    final HOTLeafPage admitted = NodeStorageEngineReader.adoptCanonicalHOTLeaf(cache, key, handoff,
        NodeStorageEngineReader.expandForCache(packed), false);

    assertNotSame(packed, admitted);
    assertTrue(packed.isClosed(), "the packed page is retired once its expanded copy exists");
    assertFalse(admitted.hasPackedBody(), "the cached leaf is mode zero");
    assertSame(admitted, handoff.getPage());
    assertTrue(admitted.isCompleteDump());
    assertEquals(ENTRIES, admitted.getEntryCount());
    for (int i = 0; i < ENTRIES; i++) {
      assertEquals(i, admitted.findEntry(key(i)));
      assertArrayEquals(value(i), admitted.getValue(i));
    }
    cache.remove(key);
  }

  @Test
  void aModeZeroLeafIsAdmittedWithoutACopy() throws Exception {
    final HOTLeafPage ordinary = read(0);
    assertFalse(ordinary.hasPackedBody());
    try (ordinary) {
      assertSame(ordinary, NodeStorageEngineReader.expandForCache(ordinary));
      assertFalse(ordinary.isClosed());
    }
    assertNull(NodeStorageEngineReader.expandForCache(null));
  }

  /**
   * A complete CAS leaf of nine-byte keys and ordinary postings, written under {@code enabledModes}.
   */
  private static HOTLeafPage read(final int enabledModes) throws Exception {
    final byte[] wire;
    try (HOTLeafPage leaf = new HOTLeafPage(7, 3, IndexType.CAS)) {
      for (int i = 0; i < ENTRIES; i++) {
        assertTrue(leaf.put(key(i), value(i)));
      }
      leaf.setCompleteDump(true);
      wire = HOTLeafPackingPolicy.serialize(CONFIG, leaf, enabledModes);
    }
    return (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(wire),
        SerializationType.DATA);
  }

  private static byte[] key(final int i) {
    return new byte[] {(byte) (i >>> 4), 5, 7, 9, 11, 13, (byte) i, 19, 23};
  }

  /** An ordinary posting of two ordinals, which a posting-frame policy shrinks. */
  private static byte[] value(final int i) {
    final byte[] posting = new byte[18];
    posting[1] = 2;
    posting[9] = (byte) i;
    posting[16] = 1;
    posting[17] = (byte) i;
    return posting;
  }
}
