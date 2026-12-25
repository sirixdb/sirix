package io.sirix.index.hot.page;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import jdk.incubator.vector.ByteVector;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A lookup that passes an indirect HOT page allocates nothing, on processors with 256-bit vectors
 * and on narrower ones (CONV-310), and it takes the child the reference takes. The budget is exact
 * zero on {@link ZeroAllocationBudget} in its drained top-tier lane (CONV-306): the vectors of the
 * search, and so its zero, exist only in top-tier code. The suite runs in the lane of normal width
 * and again in a JVM with 16-byte vectors, where a kernel that ignores the width allocates in the
 * Vector API's Java code whichever tier compiled it.
 */
@Verifies("CONV-310")
final class HOTNodeLookupAllocationTest {
  private static final int ITERATIONS = 4096;
  private static volatile long checksum;

  /** Children on both sides of each vector block, for one, two and four bytes per partial key. */
  static Stream<Arguments> nodes() {
    return IntStream.of(8, 16, 32)
                    .boxed()
                    .flatMap(bitCount -> IntStream.of(2, 8, 9, 16, 17, 32)
                                                  .mapToObj(entries -> Arguments.of(bitCount, entries)));
  }

  @ParameterizedTest(name = "{0} discriminative bits, {1} children")
  @MethodSource("nodes")
  void aLookupInOneMaskAllocatesNothing(final int bitCount, final int entries) throws Exception {
    assertLookupAllocatesNothing(HOTNodeRoutingModel.random(new SplittableRandom(1482), bitCount, entries, 3, 8, 4),
        bitCount + " bits in one mask");
  }

  /**
   * The nodes whose gather allocates nothing whatever the JVM compiled before. The 256-bit gather
   * keeps that promise up to eight discriminative bits. With more of them C2 may pass its vector to a
   * call as an object, depending on the order of compilation, which CONV-310 names as its open part.
   * The gather for narrower vectors has no such limit.
   */
  static Stream<Arguments> gatheringNodes() {
    final boolean narrow = ByteVector.SPECIES_PREFERRED.vectorBitSize() < 256;
    return nodes().filter(node -> narrow || (int) node.get()[0] <= 8);
  }

  /** The discriminative bits lie in eight key bytes, or in 16, gathered from a window of 20. */
  @ParameterizedTest(name = "{0} discriminative bits, {1} children")
  @MethodSource("gatheringNodes")
  void aLookupThatGathersKeyBytesAllocatesNothing(final int bitCount, final int entries) throws Exception {
    for (final int keyBytes : bitCount >= 16
        ? new int[] {8, 16}
        : new int[] {8}) {
      assertLookupAllocatesNothing(
          HOTNodeRoutingModel.random(new SplittableRandom(1482), bitCount, entries, 3, 20, keyBytes),
          bitCount + " bits in " + keyBytes + " of 20 key bytes");
    }
  }

  private static void assertLookupAllocatesNothing(final HOTNodeRoutingModel node, final String what) throws Exception {
    final HOTIndirectPage page = node.page();
    final SplittableRandom random = new SplittableRandom(310);
    final byte[][] probes = new byte[64][];
    final int[] expected = new int[probes.length];
    for (int i = 0; i < probes.length; i++) {
      probes[i] = node.randomKey(random, i % 8 == 0
          ? 12
          : 40);
      expected[i] = node.childIndex(probes[i]);
    }
    ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER,
        "a lookup through " + node.partials().length + " children, " + what, ITERATIONS, 3,
        new ZeroAllocationBudget.Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            long matched = 0;
            for (int i = 0; i < operations; i++) {
              final int probe = i % probes.length;
              if (page.findChildIndex(probes[probe]) == expected[probe]) {
                matched++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            checksum = matched;
            return matched;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(operations, result, "every key must reach the child the reference names");
          }
        });
  }
}
