/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-104, TXN-201: the frame of a page is not given back while a reader holds a guard on it.
 *
 * <p>
 * The interleaving is the counterexample of {@code docs/model-checking/reader-page-safety}, model
 * {@code PageGuards} with {@code Kind = "hot"}: one reader gives back the last guard, a second reader
 * takes a guard, the page is retired, and only then does the first reader look whether the page is
 * retired. The first reader must not free what the second holds.
 * </p>
 */
public final class HOTLeafGuardRetireRaceTest {

  private static final int ROUNDS = Integer.getInteger("sirix.hotGuardRace.rounds", 2_000_000);
  private static final byte[] KEY = {1, 2, 3, 4};
  private static final byte[] VALUE = "value of the first leaf".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] OTHER_VALUE = "bytes of another index".getBytes(StandardCharsets.US_ASCII);

  private static HOTLeafPage leafWith(final byte[] value) {
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.CAS);
    assertTrue(leaf.put(KEY, value));
    return leaf;
  }

  @BeforeAll
  static void initializeFrames() {
    Allocators.getInstance().init(1L << 30);
  }

  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS)
  void aRetiredLeafIsNotFreedUnderItsSecondReader() throws InterruptedException {
    final HOTLeafPage end = leafWith(VALUE);
    final AtomicReference<HOTLeafPage> handedOver = new AtomicReference<>();
    final Thread firstReader = new Thread(() -> {
      for (HOTLeafPage leaf = handedOver.get(); leaf != end; leaf = handedOver.get()) {
        if (leaf != null) {
          leaf.releaseGuard();
          handedOver.compareAndSet(leaf, null);
        }
      }
    });
    firstReader.start();

    boolean freed = false;
    byte[] read = VALUE;
    int round = 0;
    try {
      while (round < ROUNDS && !freed) {
        round++;
        final HOTLeafPage leaf = leafWith(VALUE);
        assertTrue(leaf.acquireGuard());
        handedOver.set(leaf);
        while (leaf.getGuardCount() != 0) {
          Thread.onSpinWait();
        }
        // The second reader and, once it has its guard, the thread that retires the page. One thread
        // plays both: the order is the one under test, and no hand-over delays it.
        assertTrue(leaf.acquireGuard());
        leaf.retire();
        while (handedOver.get() != null) {
          Thread.onSpinWait();
        }
        freed = leaf.isClosed();
        if (freed) {
          final HOTLeafPage other = leafWith(OTHER_VALUE);
          read = leaf.getValue(0);
          other.retire();
        }
        leaf.releaseGuard();
      }
    } finally {
      handedOver.set(end);
      firstReader.join();
      end.retire();
    }
    assertEquals(text(VALUE), text(read), "what the second reader reads under its guard, round " + round);
    assertFalse(freed, "the leaf was freed while its second reader held a guard, round " + round);
  }

  private static String text(final byte[] value) {
    return new String(value, StandardCharsets.US_ASCII);
  }
}
