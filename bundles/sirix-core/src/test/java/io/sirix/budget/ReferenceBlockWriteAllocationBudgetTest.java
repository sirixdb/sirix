package io.sirix.budget;

import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Writing the reference block of a parent page allocates nothing: the writer folds its children
 * into one {@code long} and streams them, whatever their number and the length of their fragment
 * lists.
 */
@Isolated
@Verifies("FMT-228")
final class ReferenceBlockWriteAllocationBudgetTest {

  private static final int CHILDREN = 96;

  private static final int WRITES = 512;

  @Test
  void writingTheReferenceBlockOfAParentAllocatesNothing() throws Exception {
    final PageReference[] slots = new PageReference[Constants.INP_REFERENCE_COUNT];
    final List<PageReference> present = new ArrayList<>(CHILDREN);
    final BitSet bitmap = new BitSet(Constants.INP_REFERENCE_COUNT);
    for (int child = 0; child < CHILDREN; child++) {
      final PageReference reference = new PageReference();
      // A frame offset, a key that is none, and a reference without a key.
      reference.setKey(child % 17 == 0
          ? Constants.NULL_ID_LONG
          : child % 13 == 0
              ? 4_096L * child + 3
              : 4_096L * (child + 1));
      if (child % 5 != 0) {
        reference.setHash(0x9E3779B97F4A7C15L * (child + 1));
      }
      for (int fragment = 1; fragment <= child % 4; fragment++) {
        reference.addPageFragment(new PageFragmentKeyImpl(40 - fragment, 4_096L * (child + 1) - 512L * fragment, 0, 0,
            reference.hasHash(), reference.getHashAsLong() + fragment));
      }
      slots[child * 10] = reference;
      bitmap.set(child * 10);
      present.add(reference);
    }

    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1 << 16)) {
      SerializationType.DATA.serializeFullReferencesPage(sink, slots);
      final long fullBytes = sink.writePosition();
      sink.clear();
      SerializationType.DATA.serializeBitmapReferencesPage(sink, present, bitmap);
      assertEquals(fullBytes, sink.writePosition(), "both bodies store the same bytes for the same children");

      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          "write of the reference block of a full and a bitmap body", WRITES, 3, new ZeroAllocationBudget.Workload() {
            @Override
            public void prepare(final int operations) {
              sink.clear();
            }

            @Override
            public long run(final int operations, final int plantedObjects) {
              long bytes = 0;
              for (int write = 0; write < operations; write++) {
                sink.clear();
                SerializationType.DATA.serializeFullReferencesPage(sink, slots);
                bytes += sink.writePosition();
                sink.clear();
                SerializationType.DATA.serializeBitmapReferencesPage(sink, present, bitmap);
                bytes += sink.writePosition();
                if (write < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return bytes;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals(2L * fullBytes * operations, result, "every write of the window must run");
            }
          });
      assertEquals(6, windows.bytes().length);
    }
  }

  /**
   * A page in memory holds an entry for each older fragment, and the checksum in it takes no more
   * room.
   */
  @Test
  @Verifies("FMT-249")
  void theEntryOfAFragmentTakesNoMoreMemoryForItsChecksum() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    // Its header, a revision, a key and the identifiers of its resource took 40 bytes without a
    // checksum.
    assertEquals(40L * 2 * WRITES, bytesOfEntries(2 * WRITES) - bytesOfEntries(WRITES));
  }

  /** The least of some windows that make {@code pairs} entries of both kinds. */
  private static long bytesOfEntries(final int pairs) {
    final PageReference newest = new PageReference();
    newest.setKey(4_096L);
    newest.setHash(7L);
    final PageFragmentKeyImpl[] entries = new PageFragmentKeyImpl[2 * pairs];
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < 4; window++) {
      final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int i = 0; i < pairs; i++) {
        entries[2 * i] = new PageFragmentKeyImpl(3, 8L * i, 0, 0, true, i);
        entries[2 * i + 1] = PageFragmentKeyImpl.ofNewest(4, newest, 5, 6);
      }
      least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    final PageFragmentKeyImpl entry = entries[1];
    assertEquals(new PageFragmentKeyImpl(4, 4_096L, 5, 6, true, 7L), entry);
    assertEquals(5, entry.databaseId());
    assertEquals(6, entry.resourceId());
    return least;
  }
}
