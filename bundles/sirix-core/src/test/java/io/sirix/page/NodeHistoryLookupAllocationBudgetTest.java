/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import java.util.TreeMap;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-243: the lookup of a list of at most ten revisions allocates the record it returns and that
 * record's revision array, and nothing else. The bound is what a loop allocates that creates the
 * same records from the plain model, so it holds whatever the JVM's object layout is. A lookup of a
 * node without an entry allocates nothing. Runs without a top compilation tier
 * ({@code :sirix-core:zeroAllocationBudgetTest}), so that the counter reads allocation as the code
 * writes it.
 */
@Verifies("FMT-243")
@Isolated
final class NodeHistoryLookupAllocationBudgetTest {

  private static final long PAGE_KEY = 3;

  private static final int ROUNDS = 100;

  private static volatile Object sink;

  @Test
  void aLookupAllocatesItsRecordAndNothingElse() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      if (slot % 7 != 0) {
        final int[] list = new int[1 + slot % 10];
        for (int i = 0; i < list.length; i++) {
          list[i] = slot / 20 + i * (1 + slot % 5);
        }
        entries[slot] = list;
      }
    }
    final KeyValueLeafPage page =
        read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, 200, 0, entries, new TreeMap<>()).bytes());
    try {
      final long firstKey = PAGE_KEY * SLOTS;
      for (int window = 0; window < 3; window++) {
        final long expected = allocated(slot -> {
          final int[] list = (int[]) entries[slot];
          return list == null
              ? null
              : new RevisionReferencesNode(firstKey + slot, new int[list.length]);
        });
        final long looked = allocated(slot -> page.readNodeHistory(firstKey + slot));
        assertTrue(expected > 0, "the counter is live");
        assertEquals(expected, looked, "bytes of " + ROUNDS * SLOTS + " lookups");
      }
    } finally {
      page.close();
    }
  }

  @FunctionalInterface
  private interface Lookup {
    Object of(int slot);
  }

  private static long allocated(final Lookup lookup) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long before = 0;
    for (int round = -2; round < ROUNDS; round++) {
      if (round == 0) {
        before = bean.getThreadAllocatedBytes(thread);
      }
      for (int slot = 0; slot < SLOTS; slot++) {
        sink = lookup.of(slot);
      }
    }
    return bean.getThreadAllocatedBytes(thread) - before;
  }
}
