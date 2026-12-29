/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;

import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A key which goes into a leaf below the node it parts from makes no page of its own. The writer
 * has to see that from the node before it makes a leaf for the key.
 */
@Verifies("FMT-309")
final class HOTSubInsertAllocationTest {
  private static final int NODES = 16;

  /** Tries of the same shape; the first ones load classes and link call sites. */
  private static final int ROUNDS = 6;

  /**
   * Less than the offsets of one leaf page alone, a char for each of its 512 entries, and less than a
   * put with the three path arrays of a new route. Without a top-tier compiler a put here takes 760
   * bytes: what it knows about the node, the vectors of the node search, which compiled code keeps in
   * registers, and an entry in the test's own map.
   */
  private static final long BYTES_PER_PUT = 1024;

  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aSubInsertMakesNoLeafOfItsOwn() {
    assumeTrue(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assumeTrue(bean.isThreadAllocatedMemorySupported() && bean.isThreadAllocatedMemoryEnabled());
    long least = Long.MAX_VALUE;
    for (int round = 0; round < ROUNDS; round++) {
      try (HOTRawTrie trie =
          new HOTRawTrie(directory.resolve("database" + round), IndexType.PROJECTION, VersioningType.FULL)) {
        least = Math.min(least, bytesOfSubInserts(trie, bean));
        trie.check();
      }
    }
    assertTrue(least <= NODES * BYTES_PER_PUT, least + " bytes for " + NODES + " puts");
  }

  /**
   * Below the root stand nodes of four leaves on bits 16, 17 and 20. A key with the bits 100 or 010
   * parts from the leaf there at bit 20, where the node has no place for a child: it goes into the
   * leaf.
   */
  private static long bytesOfSubInserts(final HOTRawTrie trie, final ThreadMXBean bean) {
    final PageReference[] nodes = new PageReference[NODES];
    final int[] partials = new int[NODES];
    final byte[][] keys = new byte[NODES][];
    for (int i = 0; i < NODES; i++) {
      final String prefix = "%02x00".formatted(i);
      nodes[i] = trie.node(new int[] {16, 17, 20}, new int[] {0b000, 0b001, 0b010, 0b100}, trie.leaf(1, prefix + "00"),
          trie.leaf(1, prefix + "08"), trie.leaf(1, prefix + "48", prefix + "4c"),
          trie.leaf(1, prefix + "88", prefix + "8c"));
      partials[i] = i;
      keys[i] = key(prefix + "80");
    }
    trie.install(trie.node(new int[] {4, 5, 6, 7}, partials, nodes));
    // The first change below a stored node copies the node, and the first of a leaf the leaf.
    for (int i = 0; i < NODES; i++) {
      trie.put(key("%02x0040".formatted(i)), value(2, 2));
      trie.put(key("%02x0088".formatted(i)), value(2, 3));
    }
    final byte[] value = value(2, 2);
    final long subInserts = AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get();
    final long before = bean.getCurrentThreadAllocatedBytes();
    for (final byte[] key : keys) {
      trie.put(key, value);
    }
    final long bytes = bean.getCurrentThreadAllocatedBytes() - before;
    assertEquals(NODES, AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get() - subInserts, "sub-inserts");
    return bytes;
  }
}
