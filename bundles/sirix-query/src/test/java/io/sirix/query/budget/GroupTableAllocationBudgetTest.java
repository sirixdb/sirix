/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.query.scan.ScanResult.GroupByResult;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-206's memory bound, in allocated bytes: a text that has a group costs nothing, and a grouping
 * costs its texts and tables of twelve bytes per slot, whatever the number of records.
 */
final class GroupTableAllocationBudgetTest {

  private static final int TEXT_BYTES = 8;
  private static final int ARRAY_HEADER_BYTES = 16;
  private static final int FIRST_TABLE_SLOTS = 4_096;
  private static final int REFERENCE_BYTES = 4;

  /** The text of group {@code group}, written into {@code text}. */
  private static void text(final int group, final byte[] text) {
    for (int i = 0; i < TEXT_BYTES; i++) {
      text[i] = (byte) ('a' + (group >>> (4 * i) & 0xF));
    }
  }

  private static GroupByResult grouped(final int groups, final byte[] text) {
    final GroupByResult table = new GroupByResult();
    for (int group = 0; group < groups; group++) {
      text(group, text);
      table.add(text, 0, TEXT_BYTES);
    }
    return table;
  }

  /**
   * The bytes of every table up to the one that holds {@code groups} in three quarters of its slots.
   */
  private static long tableBytes(final int groups) {
    long bytes = 0;
    int slots = FIRST_TABLE_SLOTS;
    while (true) {
      bytes += 2L * ARRAY_HEADER_BYTES + (long) slots * (REFERENCE_BYTES + Long.BYTES);
      if (groups < slots - slots / 4) {
        return bytes;
      }
      slots *= 2;
    }
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("counting a text that has a group allocates nothing")
  void countingAKnownTextAllocatesNothing() throws Exception {
    final int groups = 9_000;
    final byte[] text = new byte[TEXT_BYTES];
    final GroupByResult table = grouped(groups, text);
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "counting a text that has a group", 20_000, 3,
        (operations, plantedObjects) -> {
          for (int i = 0; i < operations; i++) {
            text(i % groups, text);
            table.add(text, 0, TEXT_BYTES);
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return operations;
        });
    assertEquals(groups, table.size());
  }

  @Test
  @Verifies("QRY-206")
  @DisplayName("a grouping of 200,000 texts allocates its texts and its tables")
  void aGroupingAllocatesItsTextsAndItsTables() {
    final byte[] text = new byte[TEXT_BYTES];
    grouped(9_000, text);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (final int groups : new int[] {3_000, 9_000, 200_000}) {
      final long before = counter.getThreadAllocatedBytes(thread);
      final GroupByResult table = grouped(groups, text);
      final long allocated = counter.getThreadAllocatedBytes(thread) - before;
      assertEquals(groups, table.size());
      final long bound = tableBytes(groups) + (long) groups * (ARRAY_HEADER_BYTES + TEXT_BYTES);
      assertTrue(allocated >= bound && allocated <= bound + 256,
          groups + " groups allocated " + allocated + " bytes, the texts and tables have " + bound);
      System.out.println(
          "group table: " + groups + " groups, " + allocated + " bytes, " + allocated / groups + " per group");
    }
  }
}
