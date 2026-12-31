package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.index.IndexType;
import io.sirix.node.json.StringNode;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import io.sirix.io.IOStorage;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

@Verifies("MEM-204")
@Isolated
final class StoredOverflowPagesTest {
  @Test
  void sharedReferenceIsChargedOnceAndOldestPayloadIsDetached() throws Exception {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null);
        var executor = Executors.newSingleThreadExecutor()) {
      final var cache = new StoredOverflowPages(2 * (1024 + StoredOverflowPages.ENTRY_BYTES));
      final var oldest = new PageReference().setKey(1);
      final var second = new PageReference().setKey(2);
      final var third = new PageReference().setKey(3);
      final var payload = new OverflowPage(new byte[1024]);
      owner.setPageReference(1, oldest);
      owner.setPageReference(2, second);
      owner.setPageReference(3, third);
      assertSame(payload, cache.retain(oldest, payload, owner, 1, 1, 1));
      final long firstCharge = cache.retainedBytes();
      assertEquals(1024 + StoredOverflowPages.ENTRY_BYTES, firstCharge);
      final var held = new CountDownLatch(1);
      final var detached = new CountDownLatch(1);
      final var reader = executor.submit(() -> {
        final var value = (OverflowPage) oldest.getPage();
        held.countDown();
        detached.await();
        return value.getDataBytes().length;
      });
      held.await();
      try {
        assertSame(payload, cache.retain(oldest, new OverflowPage(new byte[1024]), owner, 1, 1, 1));
        assertEquals(firstCharge, cache.retainedBytes());
        cache.retain(second, new OverflowPage(new byte[1024]), owner, 2, 1, 2);
        cache.retain(third, new OverflowPage(new byte[1024]), owner, 3, 2, 1);
        assertEquals(2 * firstCharge, cache.retainedBytes());
        assertNull(oldest.getPage());
        assertEquals(1, oldest.getKey());
        cache.clear(1, 2);
        assertNull(second.getPage());
        assertEquals(firstCharge, cache.retainedBytes());
        cache.clear(2, Constants.NULL_ID_LONG);
        assertNull(third.getPage());
        assertEquals(0, cache.retainedBytes());
        cache.retain(oldest, new OverflowPage(new byte[1024]), owner, 1, 1, 1);
        assertEquals(firstCharge, cache.retainedBytes());
        cache.release(oldest);
        assertNull(oldest.getPage());
        assertEquals(0, cache.retainedBytes());
      } finally {
        detached.countDown();
      }
      assertEquals(1024, reader.get());
    }
  }

  @Test
  void oversizedSpilledAndUnwrittenPagesAreNeverAdmittedOrDetached() {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final var cache = new StoredOverflowPages(1024);
      final var oversized = new PageReference().setKey(1);
      final var payload = new OverflowPage(new byte[1024]);
      owner.setPageReference(1, oversized);
      assertSame(payload, cache.retain(oversized, payload, owner, 1, 1, 1));
      assertNull(oversized.getPage());
      final var spilled = new PageReference().setKey(IOStorage.SPILL_KEY_BIT | 3);
      final var small = new OverflowPage(new byte[32]);
      owner.setPageReference(2, spilled);
      assertSame(small, cache.retain(spilled, small, owner, 2, 1, 1));
      assertNull(spilled.getPage());
      final var unwritten = new PageReference();
      unwritten.setPage(small);
      cache.release(unwritten);
      assertSame(small, unwritten.getPage());
      assertEquals(0, cache.retainedBytes());
    }
  }

  /** MEM-204: exact capacity is admitted; an admission can evict several FIFO entries. */
  @Test
  void exactCapacityAndMultipleEvictionsPreserveTheBudget() {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final long charge = 32 + StoredOverflowPages.ENTRY_BYTES;
      final var cache = new StoredOverflowPages(2 * charge);
      final var first = new PageReference().setKey(0);
      final var second = new PageReference().setKey(1);
      final var third = new PageReference().setKey(2);
      owner.setPageReference(1, first);
      owner.setPageReference(2, second);
      owner.setPageReference(3, third);
      cache.retain(first, new OverflowPage(new byte[32]), owner, 1, 1, 1);
      cache.retain(second, new OverflowPage(new byte[32]), owner, 2, 1, 1);
      assertEquals(2 * charge, cache.retainedBytes());
      final var full = new OverflowPage(new byte[(int) (2 * charge - StoredOverflowPages.ENTRY_BYTES)]);
      cache.retain(third, full, owner, 3, 1, 1);
      assertNull(first.getPage());
      assertNull(second.getPage());
      assertSame(full, third.getPage());
      assertEquals(2 * charge, cache.retainedBytes());
      cache.release(third);
      assertEquals(0, cache.retainedBytes());
      cache.retain(first, new OverflowPage(new byte[32]), owner, 1, 1, 1);
      cache.release(first); // Durable offset zero is an ordinary stored reference.
      assertNull(first.getPage());
      assertEquals(0, cache.retainedBytes());
      cache.retain(first, new OverflowPage(new byte[32]), owner, 1, 1, 1);
      cache.retain(second, new OverflowPage(new byte[32]), owner, 2, 1, 1);
      cache.retain(third, full, owner, 3, 1, 1);
      assertNull(first.getPage());
      assertNull(second.getPage());
      assertSame(full, third.getPage());
      assertEquals(2 * charge, cache.retainedBytes());
    }
  }

  /** MEM-204: resource and database clearing must preserve other owners' payloads. */
  @Test
  void clearingIsScopedAndRetiredOwnersCannotRetainPayloads() {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final var cache = new StoredOverflowPages(8192);
      final var first = new PageReference().setKey(0);
      final var second = new PageReference().setKey(1);
      owner.setPageReference(1, first);
      owner.setPageReference(2, second);
      final var payload = new OverflowPage(new byte[32]);
      cache.retain(first, payload, owner, 1, 1, 1);
      cache.retain(second, new OverflowPage(new byte[32]), owner, 2, 2, 1);
      cache.clear(2, 1);
      assertSame(payload, first.getPage());
      assertNull(second.getPage());
      assertEquals(32 + StoredOverflowPages.ENTRY_BYTES, cache.retainedBytes());
      cache.clear(Constants.NULL_ID_LONG, Constants.NULL_ID_LONG);
      assertNull(first.getPage());
      assertEquals(0, cache.retainedBytes());
      owner.markOrphaned();
      assertSame(payload, cache.retain(first, payload, owner, 1, 1, 1));
      assertNull(first.getPage());
      assertEquals(0, cache.retainedBytes());
    }
  }


  /** MEM-204: clearing an owner also retires carriers outside the frame caches. */
  @Test
  void bufferManagerClearsRetainedCarriersWithDatabaseAndResourceIsolation() {
    try (var manager = BufferManagerImpl.forVerification();
        var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final var cache = StoredOverflowPages.GLOBAL;
      final var first = new PageReference().setKey(0);
      final var second = new PageReference().setKey(1);
      final var third = new PageReference().setKey(2);
      owner.setPageReference(1, first);
      owner.setPageReference(2, second);
      owner.setPageReference(3, third);
      final var payload = new OverflowPage(new byte[32]);
      final var otherResource = new OverflowPage(new byte[32]);
      final var otherDatabase = new OverflowPage(new byte[32]);
      cache.retain(first, payload, owner, 1, 1, 1);
      cache.retain(second, otherResource, owner, 2, 1, 2);
      cache.retain(third, otherDatabase, owner, 3, 2, 1);
      manager.clearCachesForResource(1, 1);
      assertNull(first.getPage());
      assertSame(otherResource, second.getPage());
      assertSame(otherDatabase, third.getPage());
      cache.retain(first, payload, owner, 1, 1, 1);
      manager.clearCachesForDatabase(1);
      assertNull(first.getPage());
      assertNull(second.getPage());
      assertSame(otherDatabase, third.getPage());
      manager.clearAllCaches();
      assertNull(third.getPage());
      cache.retain(first, payload, owner, 1, 1, 1);
      owner.setPageReference(1, first);
      assertSame(payload, first.getPage(), "reinstalling the same reference preserves its warm payload");
      owner.setPageReference(1, new PageReference().setKey(3));
      assertNull(first.getPage(), "replacing the reference releases the old carrier");
      owner.setPageReference(1, first);
      cache.retain(first, payload, owner, 1, 1, 1);
      owner.reset();
      assertNull(first.getPage(), "frame reuse releases the old carrier");
      owner.setPageReference(1, first);
      cache.retain(first, payload, owner, 1, 1, 1);
      assertTrue(owner.tryAcquireGuard());
      owner.close();
      assertSame(payload, first.getPage(), "a live guarded owner keeps its payload");
      owner.markOrphaned();
      owner.close();
      assertNull(first.getPage(), "retirement releases the carrier even while a reader holds a guard");
      assertFalse(owner.isClosed());
      owner.releaseGuard();
      assertTrue(owner.isClosed());
    }
  }


  @Test
  void anUncachedOwnerReleasesItsCarrierWhenClosedWithoutGuards() {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final var reference = new PageReference().setKey(0);
      final var payload = new OverflowPage(new byte[32]);
      owner.setPageReference(1, reference);
      StoredOverflowPages.GLOBAL.retain(reference, payload, owner, 1, 1, 1);
      assertSame(payload, reference.getPage());
      owner.close();
      assertNull(reference.getPage());
      assertEquals(0, reference.getKey());
      assertEquals(32, payload.getDataBytes().length, "a reader already holding the carrier remains safe");
    }
  }

  @Test
  void replacingAnOverflowRecordWithAnotherOversizedRecordReleasesTheOldCarrier() {
    try (var arena = Arena.ofConfined();
        var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
            ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
      final int slot = 7;
      final long key = (1L << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
      final var reference = new PageReference().setKey(0);
      owner.setPageReference(key, reference);
      final var payload = new OverflowPage(new byte[32]);
      StoredOverflowPages.GLOBAL.retain(reference, payload, owner, key, 1, 1);
      final long absent = Fixed.NULL_NODE_KEY.getStandardProperty();
      final var replacement =
          new StringNode(key, 0, 0, 1, absent, absent, 0, new byte[100_000], LongHashFunction.xx3(), (byte[]) null);
      owner.resizeRecord(replacement, key, slot);
      assertNull(reference.getPage());
      assertNull(owner.getPageReference(key));
      assertSame(replacement, owner.getRecord(slot));
      assertEquals(100_000, replacement.getRawValue().length);
    }
  }

  /**
   * A changed link makes a record in the page longer. The page writes it again: with room to spare,
   * with its exact length near the longest record of a page, or outside when it is too long. Whatever
   * the slot had outside the page before is replaced each time.
   */
  @Test
  void aRecordWrittenAgainReleasesTheCarrierOfItsSlot() {
    final int slot = 7;
    final long key = (1L << Constants.NDP_NODE_COUNT_EXPONENT) + slot;
    final long absent = Fixed.NULL_NODE_KEY.getStandardProperty();
    int inside = 0;
    int outside = 0;
    for (int length = 1; length <= PageConstants.MAX_RECORD_SIZE; length++) {
      try (var arena = Arena.ofConfined();
          var owner = new KeyValueLeafPage(1, IndexType.DOCUMENT,
              ResourceConfiguration.newBuilder("overflowBudget").build(), 1, arena.allocate(65536), null)) {
        final var record =
            new StringNode(key, 0, 0, 1, absent, absent, 0, new byte[length], LongHashFunction.xx3(), (byte[]) null);
        record.setWriteSingleton(true);
        owner.setRecord(record);
        if (owner.getRecord(slot) != null) {
          continue; // too long for the page from the start
        }
        final var reference = new PageReference().setKey(0);
        owner.setPageReference(key, reference);
        final var payload = new OverflowPage(new byte[32]);
        StoredOverflowPages.GLOBAL.retain(reference, payload, owner, key, 1, 1);
        assertSame(payload, reference.getPage());
        record.setRightSiblingKey(key + 1_000_000);
        assertNull(reference.getPage(), "value of " + length + " bytes");
        assertNull(owner.getPageReference(key), "value of " + length + " bytes");
        if (owner.getRecord(slot) instanceof StringNode kept) {
          assertEquals(key + 1_000_000, kept.getRightSiblingKey());
          assertEquals(length, kept.getRawValue().length);
          outside++;
        } else {
          assertEquals(key + 1_000_000, record.getRightSiblingKey());
          assertEquals(length, record.getRawValue().length);
          inside++;
        }
      }
    }
    assertTrue(inside > 0 && outside > 0, inside + " inside, " + outside + " outside");
  }

}
