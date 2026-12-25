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
}
