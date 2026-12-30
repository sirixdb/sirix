package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

@Verifies("MEM-204")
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
}
