/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.expression;

import com.sun.management.ThreadMXBean;
import io.brackit.query.jdm.Item;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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

  @Test
  @DisplayName("the parents of the members are sorted only if they do not ascend")
  void parentsThatAscendAreNotSorted(@TempDir final Path directory) {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"a\":1},{\"a\":2},{\"a\":3,\"b\":0,\"a\":4}]"));
      }
    }
    try (final var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final JsonDBCollection collection = store.lookup("d");
      try (final var rtx = collection.getDatabase().beginResourceSession("r").beginNodeReadOnlyTrx()) {
        final long[] members = new long[4];
        int found = 0;
        for (long key = 1; key <= rtx.getMaxNodeKey(); key++) {
          assertTrue(rtx.moveTo(key));
          if (rtx.getName() != null && rtx.getName().getLocalName().equals("a")) {
            members[found++] = key;
          }
        }
        assertEquals(4, found);

        final CountedKeys ascending = new CountedKeys(members[0], members[1], members[2]);
        assertEquals(3, items(ascending, rtx, collection).length);
        assertEquals(0, ascending.sorts);

        final CountedKeys descending = new CountedKeys(members[2], members[1], members[0]);
        assertEquals(3, items(descending, rtx, collection).length);
        assertEquals(1, descending.sorts);

        assertNull(items(new CountedKeys(members), rtx, collection), "two members of one object");
      }
    }
  }

  private static Item @Nullable [] items(final LongArrayList keys, final JsonNodeReadOnlyTrx rtx,
      final JsonDBCollection collection) {
    return IndexExpr.itemsOf(keys, true, IndexExpr.THE_NODE, rtx, collection, null);
  }

  /** Counts how often its array is handed out, which is what sorting it takes. */
  private static final class CountedKeys extends LongArrayList {
    private int sorts;

    private CountedKeys(final long... keys) {
      super(keys);
    }

    @Override
    public long[] elements() {
      sorts++;
      return super.elements();
    }
  }

  private static NodeReferences list(final long... keys) {
    return NodeReferences.ofSortedArray(keys);
  }
}
