/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.expression;

import com.sun.management.ThreadMXBean;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-940: the node keys that a lookup takes from its posting lists, and the memory it takes for
 * them.
 */
@Verifies("QRY-940")
final class IndexKeysTest {

  @Test
  @DisplayName("no list, one list, and lists that overlap")
  void theKeysAscend() {
    assertTrue(IndexExpr.keysOf(List.<NodeReferences>of().iterator()).isEmpty());
    assertArrayEquals(new long[] {2, 5, 9}, IndexExpr.keysOf(List.of(list(2, 5, 9)).iterator()).toLongArray());
    assertArrayEquals(new long[] {1, 2, 3, 4, 7, 9},
        IndexExpr.keysOf(List.of(list(2, 9), list(1, 7), list(3, 4)).iterator()).toLongArray());
  }

  @Test
  @DisplayName("the keys of one list are held in one array of their number")
  void aListIsTakenAtItsSize() {
    final long[] keys = LongStream.range(0, 1_000).toArray();
    assertEquals(1_000, IndexExpr.keysOf(List.of(list(keys)).iterator()).elements().length);
  }

  @Test
  @DisplayName("a range over many values copies the keys a few times, not once for each value")
  void manyListsAreNotCopiedForEach() {
    final int lists = 10_000;
    final List<NodeReferences> references = LongStream.range(0, lists).mapToObj(IndexKeysTest::list).toList();
    assertEquals(lists, IndexExpr.keysOf(references.iterator()).size());
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long least = Long.MAX_VALUE;
    for (int pass = 0; pass < 5; pass++) {
      final long before = bean.getCurrentThreadAllocatedBytes();
      IndexExpr.keysOf(references.iterator());
      least = Math.min(least, bean.getCurrentThreadAllocatedBytes() - before);
    }
    // Arrays that grow by half take three times the last one, which is at most half too large.
    final long bound = 3 * (lists + lists / 2) * (long) Long.BYTES + 64L * lists;
    final long allocated = least;
    assertTrue(allocated <= bound, () -> allocated + " bytes instead of " + bound);
  }

  private static NodeReferences list(final long... keys) {
    return NodeReferences.ofSortedArray(keys);
  }
}
