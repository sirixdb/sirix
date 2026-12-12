/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.ShardedPageCache.CacheCharge;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-202 — a cache's frame bytes are its weight without the bytes of its charges that are no
 * allocator frame. The ledger keeps those bytes as the sum over the charges it holds, whichever
 * operation recorded, replaced, restored or dropped a charge.
 */
@DisplayName("Cache charge ledger")
final class CacheChargeLedgerTest {

  private final CacheChargeLedger ledger = new CacheChargeLedger();

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(0).setResourceId(0);
  }

  private static CacheCharge charge(final long nonFrameBytes) {
    return new CacheCharge(65_536L + nonFrameBytes, nonFrameBytes);
  }

  @Test
  @DisplayName("an empty ledger counts no non-frame bytes and knows no key")
  void anEmptyLedgerRetainsNothing() {
    assertEquals(0L, ledger.nonFrameBytes());
    assertNull(ledger.get(keyFor(1)));
    assertNull(ledger.remove(keyFor(1)), "dropping an unknown key drops nothing");
    assertEquals(0L, ledger.nonFrameBytes());
  }

  @Test
  @DisplayName("recording a charge adds its non-frame bytes, and another for the key exchanges the two")
  void recordingAddsAndExchanges() {
    final CacheCharge first = charge(300L);
    final CacheCharge second = charge(120L);

    assertNull(ledger.put(keyFor(1), first));
    assertSame(first, ledger.get(keyFor(1)));
    assertEquals(300L, ledger.nonFrameBytes());

    assertSame(first, ledger.put(keyFor(1), second), "the replaced charge is returned");
    assertSame(second, ledger.get(keyFor(1)));
    assertEquals(120L, ledger.nonFrameBytes(), "the non-frame bytes of the replaced charge are gone");

    ledger.put(keyFor(2), charge(50L));
    assertEquals(170L, ledger.nonFrameBytes(), "charges of different keys add up");
  }

  @Test
  @DisplayName("a charge recorded only for a key without one leaves the existing charge and its bytes")
  void recordingIfAbsent() {
    final CacheCharge existing = charge(300L);
    assertNull(ledger.putIfAbsent(keyFor(1), existing));
    assertEquals(300L, ledger.nonFrameBytes());

    assertSame(existing, ledger.putIfAbsent(keyFor(1), charge(7L)));
    assertSame(existing, ledger.get(keyFor(1)));
    assertEquals(300L, ledger.nonFrameBytes(), "the refused charge adds nothing");
  }

  @Test
  @DisplayName("dropping a key's charge takes its non-frame bytes, and only that key's")
  void dropping() {
    final CacheCharge first = charge(300L);
    ledger.put(keyFor(1), first);
    ledger.put(keyFor(2), charge(50L));

    assertSame(first, ledger.remove(keyFor(1)));
    assertNull(ledger.get(keyFor(1)));
    assertEquals(50L, ledger.nonFrameBytes());
  }

  @Test
  @DisplayName("a charge is dropped by identity: a successor's charge and its bytes stay")
  void droppingByIdentity() {
    final CacheCharge mine = charge(300L);
    final CacheCharge successor = charge(120L);
    ledger.put(keyFor(1), successor);

    assertFalse(ledger.remove(keyFor(1), mine), "another admission's charge is not mine to drop");
    assertSame(successor, ledger.get(keyFor(1)));
    assertEquals(120L, ledger.nonFrameBytes());

    assertTrue(ledger.remove(keyFor(1), successor));
    assertNull(ledger.get(keyFor(1)));
    assertEquals(0L, ledger.nonFrameBytes());
  }

  @Test
  @DisplayName("a predecessor is restored by identity: it returns with its bytes unless a successor took the key")
  void restoringAPredecessor() {
    final CacheCharge previous = charge(300L);
    final CacheCharge applied = charge(120L);
    final CacheCharge successor = charge(40L);
    ledger.put(keyFor(1), applied);

    assertTrue(ledger.replace(keyFor(1), applied, previous));
    assertSame(previous, ledger.get(keyFor(1)));
    assertEquals(300L, ledger.nonFrameBytes());

    ledger.put(keyFor(1), successor);
    assertFalse(ledger.replace(keyFor(1), applied, previous), "the successor's charge wins");
    assertSame(successor, ledger.get(keyFor(1)));
    assertEquals(40L, ledger.nonFrameBytes());
  }

  @Test
  @DisplayName("a cleared ledger starts again from nothing")
  void clearing() {
    ledger.put(keyFor(1), charge(300L));
    ledger.put(keyFor(2), charge(50L));

    ledger.clear();

    assertNull(ledger.get(keyFor(1)));
    assertEquals(0L, ledger.nonFrameBytes());
    ledger.put(keyFor(1), charge(9L));
    assertEquals(9L, ledger.nonFrameBytes(), "nothing of the cleared charges is left in the sum");
  }

  @Test
  @DisplayName("after any sequence of changes the non-frame bytes are the sum over the recorded charges")
  void theSumFollowsAnySequenceOfChanges() {
    final Random random = new Random(20261208L);
    final Map<Long, CacheCharge> model = new HashMap<>();
    for (int step = 0; step < 20_000; step++) {
      final long key = random.nextInt(16);
      final CacheCharge offered = charge(random.nextInt(4) == 0
          ? 0L
          : random.nextInt(1_000));
      final CacheCharge recorded = model.get(key);
      switch (random.nextInt(6)) {
        case 0 -> assertSame(model.put(key, offered), ledger.put(keyFor(key), offered));
        case 1 -> assertSame(model.putIfAbsent(key, offered), ledger.putIfAbsent(keyFor(key), offered));
        case 2 -> assertSame(model.remove(key), ledger.remove(keyFor(key)));
        case 3 -> {
          if (recorded != null) {
            assertTrue(ledger.remove(keyFor(key), recorded));
            model.remove(key);
          }
        }
        case 4 -> assertFalse(ledger.remove(keyFor(key), offered), "an unrecorded charge is never dropped");
        default -> {
          if (recorded != null) {
            assertTrue(ledger.replace(keyFor(key), recorded, offered));
            model.put(key, offered);
          } else {
            assertFalse(ledger.replace(keyFor(key), offered, charge(1L)), "nothing to replace");
          }
        }
      }
      assertSame(model.get(key), ledger.get(keyFor(key)));
      long expected = 0L;
      for (final CacheCharge charge : model.values()) {
        expected += charge.nonFrameBytes;
      }
      assertEquals(expected, ledger.nonFrameBytes(), "after step " + step);
    }
  }
}
