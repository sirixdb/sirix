/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a commit allocates to find the entries that a leaf must store again (TXN-313, CONV-306): one
 * key and one place for each newer leaf, however many entries the leaf that leaves the window has.
 * Runs without a top compilation tier ({@code :sirix-core:zeroAllocationBudgetTest}), so that the
 * counter reads allocation as the code writes it.
 */
@Verifies("TXN-313")
final class HOTCarryForwardAllocationBudgetTest {

  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("carry-forward").build();
  private static final int CALLS = 200;
  private static final int WINDOWS = 3;

  @BeforeAll
  static void allocator() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    Allocators.getInstance().init(1L << 30);
  }

  /**
   * A leaf with every {@code step}-th of {@code rows} keys, as it comes from the file if
   * {@code stored}.
   */
  private static HOTLeafPage leaf(final int rows, final int step, final boolean stored) throws IOException {
    final HOTLeafPage leaf = new HOTLeafPage(7, 1, IndexType.PATH);
    for (int row = 0; row < rows; row += step) {
      assertTrue(
          leaf.put(ByteBuffer.allocate(Long.BYTES).putLong(0x0102030405060000L + row).array(), new byte[] {1, 2, 3}));
    }
    if (!stored) {
      return leaf;
    }
    try (leaf; BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      new PagePersister().serializePage(CONFIG, sink, leaf, SerializationType.DATA);
      return (HOTLeafPage) new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(sink.toByteArray()),
          SerializationType.DATA);
    }
  }

  /** Bytes of {@link #CALLS} calls, the least of some windows after a warm-up. */
  private static long allocated(final int rows, final boolean stored) throws IOException {
    try (HOTLeafPage oldest = leaf(rows, 1, stored);
        HOTLeafPage newer = leaf(rows, 10, stored);
        HOTLeafPage current = leaf(rows, 1, false)) {
      final List<HOTLeafPage> newestFirst = List.of(newer, oldest);
      final long thread = Thread.currentThread().threadId();
      long least = Long.MAX_VALUE;
      for (int window = 0; window <= WINDOWS; window++) {
        final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
        for (int call = 0; call < CALLS; call++) {
          VersioningType.carryForwardAgingHOTEntries(newestFirst, current);
          VersioningType.carryForwardDifferentialDelta(newer, current);
        }
        final long bytes = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before;
        least = Math.min(least, bytes);
      }
      assertEquals(rows, current.getDirtyEntryCount(), "each entry is carried by one of the two");
      return least;
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void moreEntriesAllocateNothingMore(final boolean stored) throws IOException {
    final long few = allocated(50, stored);
    assertTrue(few > 0, "the counter is live");
    assertEquals(few, allocated(400, stored), "bytes of " + CALLS + " calls, " + few / CALLS + " each for 50 entries");
  }

  /**
   * Rebuilding a leaf allocates the leaf and one key, however many entries come from the older
   * fragment.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRebuiltLeafAllocatesNothingPerEntry(final boolean stored) throws IOException {
    final long few = allocatedByRebuilding(50, stored);
    assertTrue(few > 0, "the counter is live");
    assertEquals(few, allocatedByRebuilding(400, stored), "bytes of " + CALLS + " calls");
  }

  private static long allocatedByRebuilding(final int rows, final boolean stored) throws IOException {
    try (HOTLeafPage older = leaf(rows, 1, stored); HOTLeafPage newer = leaf(rows, 10, stored)) {
      final List<HOTLeafPage> newestFirst = List.of(newer, older);
      final long thread = Thread.currentThread().threadId();
      long least = Long.MAX_VALUE;
      for (int window = 0; window <= WINDOWS; window++) {
        final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
        for (int call = 0; call < CALLS; call++) {
          try (HOTLeafPage merged = VersioningType.INCREMENTAL.combineHOTLeafPages(newestFirst, 8, null)) {
            assertEquals(rows, merged.getEntryCount());
          }
        }
        least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
      }
      return least;
    }
  }
}
