/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.NodeKind;
import io.sirix.page.pax.ObjectKeyNameKeyRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.MemorySegment;
import java.lang.management.ManagementFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The kinds of the values of a page are read once for each page of a scan that may leave out pages
 * (QRY-208). Reading them costs no allocation, and a page that nobody asks for them has no room for
 * them.
 */
@Isolated
@Verifies("QRY-208")
final class ValueKindsAllocationBudgetTest {

  private static final int SLOTS = Constants.NDP_NODE_COUNT;
  private static final int LZ77 = 3;

  /**
   * What the regions of a page take on the storage base {@code 0e82d80411}, without their payloads.
   */
  private static final long REGIONS_BYTES = 152;

  @Test
  void readingAndAskingForTheKindsOfAPageAllocatesNothing() throws Exception {
    final byte[] directory = new byte[SLOTS * PageLayout.COMPACT_DIR_ENTRY_SIZE];
    final int[] names = new int[SLOTS / 2];
    final int[] slots = new int[SLOTS / 2];
    for (int slot = 0; slot < SLOTS; slot++) {
      final boolean member = slot % 2 == 1;
      directory[2 * slot] = (byte) (slot % 5);
      directory[2 * slot + 1] = (member
          ? NodeKind.OBJECT_NAMED_STRING
          : NodeKind.OBJECT).getId();
      if (member) {
        names[slot / 2] = 1_000 + slot % 8;
        slots[slot / 2] = slot;
      }
    }
    final byte[] body = new byte[SirixLZ77Codec.maxEncodedSize(directory.length)];
    final int bytes = SirixLZ77Codec.encode(MemorySegment.ofArray(directory), 0, directory.length, body, 0);
    final RegionTable regions = new RegionTable();
    regions.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY, ObjectKeyNameKeyRegion.encode(names, slots, names.length));
    final BytesIn<?> source = Bytes.wrapForRead(body);

    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the kinds of the values of a page", 2_000, 3,
        (operations, plantedObjects) -> {
          long proven = 0;
          for (int i = 0; i < operations; i++) {
            source.position(0);
            final SlotKindsScratch kinds = SlotKindsScratch.get();
            kinds.read(source, bytes, LZ77, SLOTS);
            kinds.noteIn(regions);
            if (regions.holdsOnlyTextOrNull(1_001)) {
              proven++;
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          assertEquals(operations, proven, "every page is proven to hold texts only");
          return operations;
        });
    assertTrue(regions.knowsValueKinds());
  }

  /**
   * Every page read makes regions, and only a condition on a text asks for the kinds of the values.
   */
  @Test
  void aPageWhoseKindsNobodyAskedForTakesNoByteForThem() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(threads.isThreadAllocatedMemoryEnabled(), "the JVM counts the bytes of a thread");
    final RegionTable[] made = new RegionTable[50];
    long least = Long.MAX_VALUE;
    for (int i = 0; i < made.length; i++) {
      final long before = threads.getCurrentThreadAllocatedBytes();
      made[i] = new RegionTable();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
    }
    assertTrue(least > 0, "the counter saw the regions");
    assertTrue(least <= REGIONS_BYTES,
        "the regions of a page take " + least + " bytes, the budget is " + REGIONS_BYTES);
  }
}
