/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.BitSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class GlobalValueDictionaryProbeFrontTest {

  @Test
  void chunkedFrontCrossesEveryOldGrowthBoundaryWithoutAWholeArrayCopy() {
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(3, 8L << 20);
    try {
      for (int id = 1; id <= 20_000; id++) {
        final byte[] value = value(id);
        final long hash = GlobalValueDictionary.valueHash(value, 0, value.length);
        final long secondaryHash = GlobalValueDictionary.secondaryValueHash(value, 0, value.length);
        assertEquals(0, front.findId(hash, secondaryHash, value, 0, value.length));
        front.put(hash, secondaryHash, value, 0, value.length, id);
      }

      for (int id = 1; id <= 20_000; id++) {
        final byte[] value = value(id);
        final long hash = GlobalValueDictionary.valueHash(value, 0, value.length);
        final long secondaryHash = GlobalValueDictionary.secondaryValueHash(value, 0, value.length);
        assertEquals(id, front.findId(hash, secondaryHash, value, 0, value.length));
      }

      assertEquals(20_000, front.entryCount());
      assertTrue(front.retainedBytes() <= 8L << 20);
      assertTrue(front.tableCapacityForTest() >= 2 * front.entryCount());
      assertTrue(front.largestBackingArrayPayloadBytesForTest() <= 256 << 10,
          "every backing array must stay below the minimum G1 humongous threshold");
    } finally {
      front.release();
    }
  }

  @Test
  void primaryHashCollisionStillComparesTheExactBytes() {
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(1, 1L << 20);
    try {
      final byte[] first = "alpha".getBytes(StandardCharsets.UTF_8);
      final byte[] second = "omega".getBytes(StandardCharsets.UTF_8);
      final long forcedPrimaryHash = 42L;
      front.put(forcedPrimaryHash, 11L, first, 0, first.length, 1);
      front.put(forcedPrimaryHash, 22L, second, 0, second.length, 2);

      assertEquals(1, front.findId(forcedPrimaryHash, 11L, first, 0, first.length));
      assertEquals(2, front.findId(forcedPrimaryHash, 22L, second, 0, second.length));
      assertEquals(0, front.findId(forcedPrimaryHash, 11L, second, 0, second.length));
    } finally {
      front.release();
    }
  }

  @Test
  void writerArenaTransferCrossesChunkBoundariesAndLeavesTheFrontOwningItsBytes() {
    final GlobalValueDictionaryWriter writer = new GlobalValueDictionaryWriter(0, 64L << 20);
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(0, 64L << 20);
    final byte[] prefix = new byte[GlobalValueDictionaryWriter.ARENA_CHUNK_BYTES - 8];
    final byte[] crossing = new byte[32];
    Arrays.fill(prefix, (byte) 0x5a);
    Arrays.fill(crossing, (byte) 0x33);
    try {
      assertEquals(1, writer.intern(prefix, 0, prefix.length));
      assertEquals(2, writer.intern(crossing, 0, crossing.length));
      writer.copyValueToProbeFront(1, front);
      writer.copyValueToProbeFront(2, front);
      writer.release();

      final long prefixHash = GlobalValueDictionary.valueHash(prefix, 0, prefix.length);
      final long prefixSecondaryHash = GlobalValueDictionary.secondaryValueHash(prefix, 0, prefix.length);
      final long crossingHash = GlobalValueDictionary.valueHash(crossing, 0, crossing.length);
      final long crossingSecondaryHash = GlobalValueDictionary.secondaryValueHash(crossing, 0, crossing.length);
      assertEquals(1, front.findId(prefixHash, prefixSecondaryHash, prefix, 0, prefix.length));
      assertEquals(2, front.findId(crossingHash, crossingSecondaryHash, crossing, 0, crossing.length),
          "the front's independently owned copy must survive release of the source arena");
    } finally {
      writer.release();
      front.release();
    }
  }

  @Test
  void budgetRefusalHappensBeforeTheChunkThatWouldCrossIt() {
    final long budget = 512L << 10;
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(2, budget);
    try {
      final GlobalDictionaryBudgetExceededException refusal =
          assertThrows(GlobalDictionaryBudgetExceededException.class, () -> {
            for (int nextId = 1;; nextId++) {
              final byte[] value = ("value-" + nextId + "-" + "x".repeat(96)).getBytes(StandardCharsets.UTF_8);
              final long hash = GlobalValueDictionary.valueHash(value, 0, value.length);
              final long secondaryHash = GlobalValueDictionary.secondaryValueHash(value, 0, value.length);
              front.put(hash, secondaryHash, value, 0, value.length, nextId);
            }
          });
      assertTrue(front.retainedBytes() <= budget);
      assertTrue(refusal.breachingBytes() > budget);
      assertEquals("projected-resident", refusal.breachingTerm());
    } finally {
      front.release();
    }
  }

  @Test
  @DisplayName("FMT-308: the hash order hands out every entry once, in slices that never split a third-level node")
  void hashOrderSlicesNeverSplitAThirdLevelNode() {
    final int entries = 40_000;
    final int idBase = 700;
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(0, 32L << 20);
    try {
      final long[] hashes = new long[entries + 1];
      for (int id = 1; id <= entries; id++) {
        final byte[] value = value(id);
        hashes[id] = GlobalValueDictionary.valueHash(value, 0, value.length);
        front.put(hashes[id], id * 31L, value, 0, value.length, id);
      }

      final GlobalValueDictionaryProbeFront.HashOrder order = front.orderByHash(idBase);
      final BitSet seen = new BitSet();
      int previousPrefix = -1;
      int slices = 0;
      while (order.nextSlice()) {
        slices++;
        assertTrue(order.size() > 0 && order.size() <= GlobalValueDictionaryRadix.MAX_LOOKUP_SLICE_ENTRIES);
        assertTrue(prefix(order.hashAt(0)) > previousPrefix, "a slice starts with a new third-level node");
        for (int index = 0; index < order.size(); index++) {
          final int id = order.idAt(index) - idBase;
          assertEquals(hashes[id], order.hashAt(index));
          assertEquals(id * 31L, order.secondaryHashAt(index));
          assertFalse(seen.get(id), "id " + id + " was handed out twice");
          seen.set(id);
          assertTrue(prefix(order.hashAt(index)) >= previousPrefix, "entries of one node lie side by side");
          previousPrefix = prefix(order.hashAt(index));
        }
      }
      assertEquals(entries, seen.cardinality());
      assertEquals(3, slices, "40,000 entries fill three slices of up to 16,384");
      assertFalse(order.nextSlice());
      assertEquals(0, order.size());
    } finally {
      front.release();
    }
  }

  @Test
  @DisplayName("FMT-308: a third-level node with more entries than a slice still gets one slice of its own")
  void aCrowdedThirdLevelNodeIsNotSplit() {
    final int crowded = GlobalValueDictionaryRadix.MAX_LOOKUP_SLICE_ENTRIES + 10;
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(0, 32L << 20);
    try {
      for (int id = 1; id <= crowded + 2; id++) {
        final byte[] value = value(id);
        final long prefix = id == 1
            ? 4L
            : id == 2
                ? 6L
                : 5L;
        front.put(prefix << 48 | id, id, value, 0, value.length, id);
      }
      final GlobalValueDictionaryProbeFront.HashOrder order = front.orderByHash(0);
      assertTrue(order.nextSlice());
      assertEquals(1, order.size());
      assertEquals(1, order.idAt(0));
      assertTrue(order.nextSlice());
      assertEquals(crowded, order.size());
      assertTrue(order.nextSlice());
      assertEquals(1, order.size());
      assertEquals(2, order.idAt(0));
      assertFalse(order.nextSlice());
    } finally {
      front.release();
    }
  }

  @Test
  @DisplayName("FMT-308: a front that says it can hold a batch never refuses one of its values")
  void canHoldIsKeptForTheWholeBatch() {
    final int valueBytes = 1_000;
    final int batch = 200;
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(0, 4L << 20);
    try {
      int id = 0;
      while (front.canHold(batch, (long) batch * valueBytes)) {
        for (int entry = 0; entry < batch; entry++) {
          final byte[] value = Arrays.copyOf(value(++id), valueBytes);
          front.put(GlobalValueDictionary.valueHash(value, 0, value.length), id, value, 0, value.length, id);
        }
      }
      assertTrue(id >= 2_000, "a 4 MiB front holds at least half its budget in values, was " + id);
      assertTrue(front.retainedBytes() <= 4L << 20);
      assertFalse(front.canHold(Integer.MAX_VALUE, 0L), "the entry count is a limit of its own");
      assertFalse(front.canHold(1, Long.MAX_VALUE), "the sum must not overflow into a yes");
      assertTrue(front.canHold(0, 0L), "an empty batch always fits");
    } finally {
      front.release();
    }
    assertThrows(IllegalStateException.class, () -> front.canHold(1, 1L));
    assertThrows(IllegalStateException.class, () -> front.orderByHash(0));
  }

  @Test
  void releaseMakesTheFrontUnusable() {
    final GlobalValueDictionaryProbeFront front = new GlobalValueDictionaryProbeFront(0, 1L << 20);
    front.release();
    final byte[] value = {1};
    assertThrows(IllegalStateException.class, () -> front.findId(1L, 2L, value, 0, value.length));
    assertThrows(IllegalStateException.class, () -> front.put(1L, 2L, value, 0, value.length, 1));
  }

  private static int prefix(final long hash) {
    return (int) (hash >>> 48);
  }

  private static byte[] value(final int id) {
    return ("value-" + id + "-" + Integer.toUnsignedString(id * 0x9E3779B9, 36)).getBytes(StandardCharsets.UTF_8);
  }
}
