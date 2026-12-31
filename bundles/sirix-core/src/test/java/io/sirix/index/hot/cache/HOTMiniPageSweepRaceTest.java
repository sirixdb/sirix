/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.cache;

import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTMiniPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * A sweep of the mini pages promises that no entry from before it survives. A lookup that starts
 * after the sweep raised the generation, and before the sweep removes the page, extends the page it
 * still finds. The extended copy must not bring the old entries back.
 *
 * <p>
 * The interleaving is a counterexample of the model {@code MiniPages}. The predicate of the sweep
 * runs between the two steps, so it releases the lookup at the right moment.
 * </p>
 */
public final class HOTMiniPageSweepRaceTest {

  private static final int SWEEPS = 20_000;
  private static final int OLD_VALUE_BYTES = 512;
  private static final byte[] OLD_SLOT = {1};
  private static final byte[] NEW_SLOT = {2};
  private static final long NO_SIDE_REFERENCE = -1;

  /** Control: a lookup after the sweep finds nothing old. */
  @Test
  void aLookupAfterTheSweepLeavesNoOldEntry() {
    final HOTMiniPageCache cache = new HOTMiniPageCache(1 << 20);
    admit(cache, OLD_SLOT, new byte[OLD_VALUE_BYTES]);
    cache.invalidate(key -> true);
    admit(cache, NEW_SLOT, new byte[] {2});
    assertFalse(holdsOldEntry(cache));
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void aLookupBesideTheSweepLeavesNoOldEntry() throws InterruptedException {
    for (int sweep = 0; sweep < SWEEPS; sweep++) {
      final HOTMiniPageCache cache = new HOTMiniPageCache(1 << 20);
      admit(cache, OLD_SLOT, new byte[OLD_VALUE_BYTES]);
      final CountDownLatch generationRaised = new CountDownLatch(1);
      final Thread lookup = new Thread(() -> {
        while (generationRaised.getCount() > 0) {
          Thread.onSpinWait();
        }
        admit(cache, NEW_SLOT, new byte[] {2});
      });
      lookup.start();
      final int spins = sweep % 64 * 16;
      cache.invalidate(key -> {
        generationRaised.countDown();
        for (int spin = spins; spin > 0; spin--) {
          Thread.onSpinWait();
        }
        return true;
      });
      lookup.join();
      assertFalse(holdsOldEntry(cache), "sweep " + sweep + ": an entry from before the sweep is served after it");
    }
  }

  private static void admit(final HOTMiniPageCache cache, final byte[] slot, final byte[] value) {
    final PageReference key = key();
    cache.admit(key, cache.generation(key), 1, slot, NO_SIDE_REFERENCE, new HOTLeafEntry(value, null));
  }

  private static boolean holdsOldEntry(final HOTMiniPageCache cache) {
    final HOTMiniPage page = cache.getAndGuard(key());
    if (page == null) {
      return false;
    }
    try {
      return page.find(OLD_SLOT, NO_SIDE_REFERENCE) >= 0;
    } finally {
      page.releaseGuard();
    }
  }

  private static PageReference key() {
    return new PageReference().setKey(4096).setDatabaseId(1).setResourceId(1);
  }
}
