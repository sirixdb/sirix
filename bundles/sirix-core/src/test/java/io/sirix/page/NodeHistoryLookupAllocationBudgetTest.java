/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.node.RevisionListCodec;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.spec.Verifies;
import io.sirix.utils.NativeVectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.TreeMap;
import java.util.stream.IntStream;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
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
      assertLookupsAllocateTheirRecords(entries, page, firstKey);
    } finally {
      page.close();
    }
  }

  /**
   * FMT-244: both parts of a joined list are decoded into memory of the thread. The lists stay below
   * the 64 revisions from which on the vector code may be used, which allocates without the top tier.
   */
  @Test
  @Verifies("FMT-244")
  void aLookupOfAJoinedListAllocatesItsRecordAndNothingElse() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final Object[] entries = new Object[SLOTS];
    final int[] common = NodeHistoryJoinedListsConformanceTest.irregular(40, 50);
    for (int slot = 0; slot < 40; slot++) {
      final int first = slot / 2;
      final int omitted = common[10 + slot % 5];
      entries[slot] = IntStream.concat(IntStream.of(first), Arrays.stream(common))
                               .filter(revision -> revision != omitted)
                               .toArray();
    }
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 200, entries, false);
    final KeyValueLeafPage page = read(UNSALTED, write(UNSALTED, working));
    working.close();
    try {
      assertEquals(40, NodeHistoryFrame.joinedLists(page.getSlottedPage()), "fixture");
      assertLookupsAllocateTheirRecords(entries, page, PAGE_KEY * SLOTS);
    } finally {
      page.close();
    }
  }

  /**
   * Vector code that is not compiled is slower than the loops it replaces and makes objects, so a
   * process reads its first long lists without it. Afterwards it uses the vectors of the machine,
   * which without the top tier shows in their objects.
   */
  @Test
  @Verifies("FMT-241")
  void longListsAreReadWithVectorsOnlyOnceAProcessIsWarm() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final int[] list = NodeHistoryJoinedListsConformanceTest.irregular(40, 500);
    final byte[] packed = NodeHistoryImage.packed(list);
    final MemorySegment source = MemorySegment.ofArray(Arrays.copyOf(packed, packed.length + RevisionListCodec.SLACK));
    try {
      // One slot in 64, for 1,600 lists.
      final long expected = allocated(slot -> slot % 64 == 0
          ? new int[list.length]
          : null);
      final Lookup decode = slot -> slot % 64 == 0
          ? RevisionListCodec.decode(source, 0, packed.length)
          : null;
      BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
      assertEquals(expected, allocated(decode));
      BitUnpackSimd.setWarmupRemainingForTesting(0);
      final long warm = allocated(decode);
      assertEquals(NativeVectors.WIDTH_256, warm > expected, "a warm process allocated " + warm + " bytes, the lists "
          + expected);
    } finally {
      BitUnpackSimd.resetWarmupForTesting();
    }
  }

  private static void assertLookupsAllocateTheirRecords(final Object[] entries, final KeyValueLeafPage page,
      final long firstKey) {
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
