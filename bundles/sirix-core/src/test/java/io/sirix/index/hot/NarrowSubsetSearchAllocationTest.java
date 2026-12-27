package io.sirix.index.hot;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The search of a HOT node on a processor without 256-bit vectors allocates nothing before the top
 * compiler tier either (CONV-310 clause 3). A vector form cannot pass this: until that tier has
 * compiled it, every vector is a Java object.
 */
@Verifies("CONV-310")
final class NarrowSubsetSearchAllocationTest {
  private static volatile int found;

  @Test
  void theSearchForNarrowVectorsAllocatesNothingInAnyTier() throws Exception {
    final byte[] bytes = new byte[SparsePartialKeys.MAX_ENTRIES];
    final short[] shorts = new short[SparsePartialKeys.MAX_ENTRIES];
    final int[] ints = new int[SparsePartialKeys.MAX_ENTRIES];
    for (int i = 0; i < ints.length; i++) {
      ints[i] = i * 0x01010101;
      shorts[i] = (short) ints[i];
      bytes[i] = (byte) ints[i];
    }
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the subset search without vectors", 4096, 3,
        new ZeroAllocationBudget.Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            int matches = 0;
            for (int i = 0; i < operations; i++) {
              final int entries = 1 + i % SparsePartialKeys.MAX_ENTRIES;
              matches |= NarrowSubsetSearch.search(bytes, entries, (byte) i);
              matches |= NarrowSubsetSearch.search(shorts, entries, (short) (i * 0x0101));
              matches |= NarrowSubsetSearch.search(ints, entries, i * 0x01010101);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            found = matches;
            return matches;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertTrue(result != 0, "the first entry is zero and matches every key");
          }
        });
  }
}
