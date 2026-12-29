package io.sirix.index.hot.page;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.index.IndexType;
import java.lang.foreign.Arena;
import java.util.Arrays;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exact unsigned lookup and zero-allocation contract, also run with 128-bit HotSpot vectors. The
 * zero is an exact-zero budget on {@link ZeroAllocationBudget} in its drained top-tier lane
 * (CONV-306): the lookup's vectors, and so its zero, exist only in top-tier code.
 */
final class HOTLeafLookupAllocationTest {
  private static final int ITERATIONS = 4096;
  private static volatile int checksum;

  @ParameterizedTest
  @ValueSource(ints = {0, 7, 8, 9, 15, 16, 17, 31})
  void cachedLookupsAllocateNothing(final int discriminativeBits) throws Exception {
    final int count = discriminativeBits == 0
        ? 32
        : discriminativeBits + 1;
    final byte[][] keys = new byte[count][];
    final byte[] value = {1};
    try (Arena arena = Arena.ofConfined();
        HOTLeafPage writer = new HOTLeafPage(1, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0)) {
      for (int i = 0; i < count; i++) {
        // Zero plus single-bit words require a distinct discriminative bit per adjacent pair.
        keys[i] = key(discriminativeBits == 0
            ? i
            : i == 0
                ? 0
                : 1 << (i - 1));
        assertTrue(writer.put(keys[i], value));
      }
      final char[] offsets = new char[HOTLeafPage.MAX_ENTRIES];
      for (int i = 0; i < count; i++) {
        offsets[i] = (char) writer.getSlotOffset(i);
      }
      // Exercise the decoded image. The writer deliberately does not rebuild routing after put.
      try (HOTLeafPage page = new HOTLeafPage(1, 1, IndexType.PROJECTION, writer.slots(), null, offsets, count,
          writer.getUsedSlotsSize(), writer.getCommonPrefix(), writer.getCommonPrefixLen())) {
        verifyLookups(page, keys);
      }
    }
  }

  private static void verifyLookups(final HOTLeafPage page, final byte[][] keys) throws Exception {
    final int count = keys.length;
    final byte[][] probes = new byte[count * 2 + 2][];
    final byte[][] padded = new byte[probes.length][];
    final int[] expected = new int[probes.length];
    for (int i = 0; i < count; i++) {
      probes[i * 2] = keys[i];
      probes[i * 2 + 1] = keys[i].clone();
      probes[i * 2 + 1][3] |= 1;
    }
    probes[probes.length - 2] = new byte[0];
    probes[probes.length - 1] = key(-1);
    for (int i = 0; i < probes.length; i++) {
      // JDK unsigned lexicographic ordering is the independent match/insertion-point oracle.
      expected[i] = Arrays.binarySearch(keys, probes[i], Arrays::compareUnsigned);
      padded[i] = Arrays.copyOf(probes[i], probes[i].length + 5);
      Arrays.fill(padded[i], probes[i].length, padded[i].length, (byte) 0xA5);
      assertEquals(expected[i], page.findEntry(probes[i]));
      assertEquals(expected[i], page.findEntry(padded[i], probes[i].length));
    }
    ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER,
        "prepared cached lookups over " + count + " entries", ITERATIONS, 3, new ZeroAllocationBudget.Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            long matched = 0;
            for (int i = 0; i < operations; i++) {
              final int probe = i % probes.length;
              if (page.findEntry(probes[probe]) == expected[probe]) {
                matched++;
              }
              if (page.findEntry(padded[probe], probes[probe].length) == expected[probe]) {
                matched++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            checksum = (int) matched;
            return matched;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(2L * operations, result, "both lookup overloads must match unsigned key order");
          }
        });
  }

  private static byte[] key(final int word) {
    return new byte[] {(byte) (word >>> 24), (byte) (word >>> 16), (byte) (word >>> 8), (byte) word};
  }
}
