/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** FMT-263 and FMT-271: a time as text and back allocates 0 bytes, in each of the five forms. */
@Isolated
@Verifies("FMT-263")
@Verifies("FMT-271")
final class TimestampTextAllocationTest {

  private static final int OPERATIONS = 40_000;
  private static final String[] TEXTS = {"2024-02-29", "2024-02-29T12:34:56", "2024-02-29 12:34:56",
      "2024-02-29T12:34:56Z", "2024-02-29T12:34:56.789Z", "2024-02-30T12:34:56.789Z"};

  @Test
  void readingAndWritingATimeAllocatesNothing() throws Exception {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(32L * TEXTS.length);
      for (int i = 0; i < TEXTS.length; i++) {
        MemorySegment.copy(MemorySegment.ofArray(TEXTS[i].getBytes(StandardCharsets.US_ASCII)), 0, page, 32L * i,
            TEXTS[i].length());
      }
      final int[] lengths = new int[TEXTS.length];
      for (int i = 0; i < TEXTS.length; i++) {
        lengths[i] = TEXTS[i].length();
      }
      final byte[] target = new byte[TimestampText.MAX_LENGTH];
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "a time as text and back", OPERATIONS, 3, (operations, plantedObjects) -> {
            long written = 0;
            for (int i = 0; i < operations; i++) {
              final int text = i % lengths.length;
              final int timeClass = TimestampText.classOf(page, 32L * text, lengths[text]);
              final long number = TimestampText.parse(page, 32L * text, timeClass);
              if (number != TimestampText.NOT_A_TIME) {
                written += TimestampText.write(number, timeClass, target, 0);
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return written;
          });
      long expected = 0;
      for (int i = 0; i < OPERATIONS; i++) {
        expected += i % 6 == 5
            ? 0
            : lengths[i % 6];
      }
      assertEquals(expected, windows.results()[0], "every valid text must be written");
    }
  }
}
