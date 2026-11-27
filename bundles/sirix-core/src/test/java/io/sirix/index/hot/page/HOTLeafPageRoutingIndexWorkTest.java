/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Work budget of a packed leaf lookup: a present key is found by the leaf's routing index
 * (partial-key equality plus one candidate check), without the binary search the index exists to
 * avoid. The gated counter {@link HOTLeafPage#suffixProbeReads()} does not count successful
 * routing-index candidate checks and counts every suffix load of the fallback binary search, so a
 * present key costs zero probes and an absent key, which the index cannot place, costs at least
 * one.
 */
@Isolated
final class HOTLeafPageRoutingIndexWorkTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("routing-index-work").build();

  private static byte[] key(final int row) {
    return ByteBuffer.allocate(10).put((byte) 41).put((byte) 42).putLong(0x0102030405060700L + 3L * row).array();
  }

  @Test
  void aPresentKeyOfAPackedLeafIsFoundByTheRoutingIndexWithoutABinarySearch() throws Exception {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    try (HOTLeafPage leaf = new HOTLeafPage(9, 1, IndexType.NAME);
        MemorySegmentBytesOut out = new MemorySegmentBytesOut(64 * 1024)) {
      for (int row = 0; row < 16; row++) {
        assertTrue(leaf.put(key(row), new byte[] {(byte) row, 1}));
      }
      new PagePersister().serializePage(CONFIG, out, leaf, SerializationType.DATA);
      try (HOTLeafPage packed = (HOTLeafPage) new PagePersister().deserializePage(CONFIG,
          new ByteArrayBytesIn(out.toByteArray()), SerializationType.DATA)) {
        for (int row = 0; row < 16; row++) {
          final long before = HOTLeafPage.suffixProbeReads();
          final int index = packed.findEntry(key(row));
          assertEquals(1L, HOTLeafPage.suffixProbeReads() - before, "row " + row + ": one candidate check, no search");
          assertEquals(row, packed.getValue(index)[0], "row " + row);
        }
        final long before = HOTLeafPage.suffixProbeReads();
        assertTrue(packed.findEntry(
            ByteBuffer.allocate(10).put((byte) 41).put((byte) 42).putLong(0x0102030405060701L).array()) < 0);
        assertTrue(HOTLeafPage.suffixProbeReads() - before > 1, "an absent key is placed by the counted search");
      }
    }
  }
}
