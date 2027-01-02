/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.lang.management.ManagementFactory;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-290: the test for one key, the read of all keys into an array of the caller, and the fold of changes into a list
 * that lies on a page allocate nothing, whichever form the list has. Nor does a lookup that counts a chunk, compares it
 * with another and reads it.
 */
@Isolated
@Verifies("FMT-290")
@DisplayName("Long posting lists allocate nothing")
final class LongPostingListAllocationBudgetTest {

  private static final int OPERATIONS = 512;

  /** Keeps an accumulator escaping, so that it is not taken apart into registers. */
  @SuppressWarnings("unused")
  private static volatile Object escaped;

  @ParameterizedTest(name = "{0} keys, {1} apart")
  @CsvSource({"65, 900, 1", "1000, 60, 1", "10000, 6, 1", "30000, 2, 2"})
  void testsReadsAndFoldsAllocateNothing(final int count, final int gap, final byte form) throws Exception {
    final char[] keys = new char[count];
    for (int key = 0; key < count; key++) {
      keys[key] = (char) (gap * key + (key % 3 == 0
          ? 1
          : 0));
    }
    final byte[] buffer = new byte[PackedGaps.BUFFER_LENGTH];
    final int length = NodeReferencesSerializer.serializeChunk(keys, count, buffer);
    assertEquals(form, buffer[0], "the form of the list");
    final byte[] list = new byte[length];
    System.arraycopy(buffer, 0, list, 0, length);
    final char[] read = new char[count];

    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "long list of " + count + " keys", OPERATIONS, 3,
        new Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            long found = 0;
            for (int operation = 0; operation < operations; operation++) {
              final int place = operation % count;
              if (NodeReferencesSerializer.chunkContains(list, 0, length, keys[place])) {
                found++;
              }
              found += NodeReferencesSerializer.readChunk(list, 0, length, read);
              final NodeReferencesSerializer.ChunkScratch scratch =
                  NodeReferencesSerializer.ChunkScratch.ofThread().clear();
              scratch.change(keys[place], true);
              scratch.change(keys[count - 1] + 1 + place % 16, false);
              final int changed = scratch.apply(list, 0, length);
              found += NodeReferencesSerializer.chunkCount(scratch.result(), 0, changed);
              if (operation < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return found;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals((1L + 2L * count) * operations, result, "one key goes and one comes");
          }
        });
  }

  /**
   * Most lists of an index are short, and each lookup of one makes an accumulator. It is as large as before there were
   * packed gaps: 40 bytes and an array for eight keys. Only the first long list makes room for long lists.
   */
  @Test
  @DisplayName("a lookup without a long list does not pay for the state of one")
  void lookupsOfShortListsPayNothingForLongOnes() {
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.CAS);
    try {
      assertTrue(leaf.put(new byte[] {1}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {3, 5, 8}))));
      assertTrue(leaf.put(new byte[] {2}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {1, 9}))));
      assertTrue(leaf.put(new byte[] {3}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {4}))));
      final long delta = Integer.toUnsignedLong(PostingDeltas.suffix(0, false));
      final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      final long thread = Thread.currentThread().threadId();
      long least = Long.MAX_VALUE;
      for (int window = 0; window < 20; window++) {
        final long before = bean.getThreadAllocatedBytes(thread);
        for (int operation = 0; operation < OPERATIONS; operation++) {
          final ChunkAccumulator accumulator = new ChunkAccumulator();
          accumulator.addChunk(leaf, leaf.valueRef(0), 0);
          accumulator.applyDelta(leaf, leaf.valueRef(2), 0, delta, null);
          accumulator.addChunk(leaf, leaf.valueRef(1), 1L << 16);
          escaped = accumulator;
          assertEquals(6, accumulator.compactCount());
        }
        least = Math.min(least, (bean.getThreadAllocatedBytes(thread) - before) / OPERATIONS);
      }
      assertTrue(least >= 80, "the accumulator escapes: " + least);
      assertTrue(least <= 40 + 16 + 8 * Long.BYTES, "bytes of a lookup of short lists: " + least);
    } finally {
      leaf.close();
    }
  }

  /**
   * A reader that wants a bitmap gets one from keys that are added one by one. What the bitmap itself allocates for a key
   * is the library's; nothing may come on top of it. An object for each key costs a scan more cache lines than the list.
   */
  @ParameterizedTest(name = "{0} keys in lists of {1}")
  @CsvSource({"500, 50", "500, 500", "6000, 50", "6000, 60", "6000, 6000"})
  void aBitmapOfTheKeysCostsOnlyWhatItsKeysCost(final int count, final int ofOneList) throws Exception {
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.VALIDTIME);
    try {
      final long[] keys = new long[count];
      final int lists = count / ofOneList;
      for (int list = 0; list < lists; list++) {
        final long[] ofList = new long[ofOneList];
        for (int key = 0; key < ofOneList; key++) {
          ofList[key] = 7L * key;
          keys[list * ofOneList + key] = (long) list << 16 | ofList[key];
        }
        assertTrue(leaf.put(new byte[] {(byte) list}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(ofList))));
      }
      final long plain = leastAllocated(() -> {
        final Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (final long key : keys) {
          bitmap.addLong(key);
        }
        return bitmap;
      });
      final long read = leastAllocated(() -> {
        final ChunkAccumulator accumulator = new ChunkAccumulator();
        for (int list = 0; list < lists; list++) {
          accumulator.addChunk(leaf, leaf.valueRef(list), (long) list << 16);
        }
        return accumulator.toNodeReferencesAndReset().getNodeKeys();
      });
      // The runs of up to 512 keys that are collected first, the state for long lists, and the copies of the lists.
      assertTrue(read <= plain + 4 * 512 * Long.BYTES + 4_096 + 4L * count,
          "bytes for " + count + " keys: " + read + ", the bitmap alone: " + plain);
    } finally {
      leaf.close();
    }
  }

  private static long leastAllocated(final Supplier<Roaring64Bitmap> work) {
    final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < 20; window++) {
      final long before = bean.getThreadAllocatedBytes(thread);
      escaped = work.get();
      least = Math.min(least, bean.getThreadAllocatedBytes(thread) - before);
    }
    return least;
  }

  /** What a walk over an index does with a chunk: take it from its leaf with a change, count it, compare it, read it. */
  @ParameterizedTest(name = "a lookup of {0} keys, {1} apart")
  @CsvSource({"65, 900", "1000, 60", "1023, 60", "1025, 60", "10000, 6", "30000, 2"})
  void lookupsAllocateNothing(final int count, final int gap) throws Exception {
    final long[] keys = new long[count];
    final long[] others = new long[count];
    for (int key = 0; key < count; key++) {
      keys[key] = (long) gap * key;
      others[key] = (long) gap * key + 1;
    }
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.VALIDTIME);
    try {
      assertTrue(leaf.put(new byte[] {1}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(keys))));
      assertTrue(leaf.put(new byte[] {2}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(others))));
      assertTrue(leaf.put(new byte[] {3}, NodeReferencesSerializer.serialize(NodeReferences.ofSortedArray(new long[] {0}))));
      final ChunkAccumulator lookup = ChunkAccumulator.forChunkLookup();
      final ChunkAccumulator other = ChunkAccumulator.forChunkLookup();
      // Never reads in runs, which need more room. So 1,023 keys and a change fill its buffer to the last place.
      final ChunkAccumulator whole = ChunkAccumulator.forChunkLookup();
      final long removal = Integer.toUnsignedLong(PostingDeltas.suffix(0, true));

      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "lookup of " + count + " keys", OPERATIONS, 3,
          new Workload() {
            @Override
            public long run(final int operations, final int plantedObjects) {
              long found = 0;
              for (int operation = 0; operation < operations; operation++) {
                lookup.reset();
                lookup.addChunk(leaf, leaf.valueRef(0), 0);
                lookup.applyDelta(leaf, leaf.valueRef(2), 0, removal, null);
                other.reset();
                other.addChunk(leaf, leaf.valueRef(1), 0);
                found += lookup.size();
                whole.reset();
                whole.addChunk(leaf, leaf.valueRef(0), 0);
                whole.applyDelta(leaf, leaf.valueRef(2), 0, removal, null);
                found += whole.compactCount();
                lookup.reset();
                lookup.addChunk(leaf, leaf.valueRef(0), 0);
                lookup.applyDelta(leaf, leaf.valueRef(2), 0, removal, null);
                found += lookup.intersects(other)
                    ? 1
                    : 0;
                for (int run = lookup.nextRun(); run != 0; run = lookup.nextRun()) {
                  found += run;
                }
                if (operation < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return found;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals(3L * (count - 1) * operations, result, "one key is removed and none is shared");
            }
          });
    } finally {
      leaf.close();
    }
  }
}
