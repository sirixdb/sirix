/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.io.DurabilityFence;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The TXN-705 guard runs for every positioned page read and write through a writer, and every
 * opened resource asks for its published root.
 */
@Isolated
@Verifies("TXN-705")
final class GuardedChannelAllocationBudgetTest {
  private static final int TRANSFERS = 1024;

  @Test
  void guardedPageTransfersReuseTheCallersBuffer(@TempDir final Path directory) throws Exception {
    final ByteBuffer page = ByteBuffer.allocateDirect(4096);
    final DurabilityFence fence = DurabilityFence.of(directory);
    try (final FileChannel channel = fence.guard(FileChannel.open(directory.resolve("data"), StandardOpenOption.CREATE,
        StandardOpenOption.READ, StandardOpenOption.WRITE), false)) {
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "guarded positional writes and reads", TRANSFERS, 3, (operations, plantedObjects) -> {
            long bytes = 0;
            for (int i = 0; i < operations; i++) {
              final long position = (long) (i & 1) * page.capacity();
              bytes += channel.write(page.clear(), position);
              bytes += channel.read(page.clear(), position);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return bytes;
          });
      for (int window = 0; window < windows.results().length; window++) {
        assertEquals(2L * page.capacity() * TRANSFERS * (1 + (window & 1)), windows.results()[window]);
      }
    } finally {
      DurabilityFence.discardUnder(directory);
    }
  }

  /**
   * Opening a resource builds no path and looks nothing up while no resource of the process is
   * fenced: beside a healthy writer, and again after fences came and went in every way they can.
   */
  @Test
  void openingAResourceCostsNothingWhileNoResourceIsFenced(@TempDir final Path directory) throws Exception {
    final Path resource = directory.resolve("orders");
    final UberPage published = new UberPage(2);
    try {
      DurabilityFence.of(resource.resolve("data"));
      final Path removed = directory.resolve("removed").resolve("data");
      DurabilityFence.of(removed).leaveHistoryInDoubt(published, new IOException("injected"));
      final Path replaced = directory.resolve("replaced").resolve("data");
      DurabilityFence.of(replaced).leaveHistoryInDoubt(published, new IOException("injected"));
      DurabilityFence.moveUnder(removed, replaced);
      final DurabilityFence ended = DurabilityFence.of(directory.resolve("ended"));
      DurabilityFence.discardUnder(directory.resolve("ended"));
      ended.leaveHistoryInDoubt(published, new IOException("injected"));
      DurabilityFence.discardUnder(directory.resolve("replaced"));

      final UberPage beacon = new UberPage(3);
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the published root of a resource without a fence",
          TRANSFERS, 3, (operations, plantedObjects) -> {
            long same = 0;
            for (int i = 0; i < operations; i++) {
              if (DurabilityFence.openingRoot(resource, beacon) == beacon) {
                same++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return same;
          });
    } finally {
      DurabilityFence.discardUnder(directory);
    }
  }
}
