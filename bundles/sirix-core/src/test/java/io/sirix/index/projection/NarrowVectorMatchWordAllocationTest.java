/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.index.projection.ProjectionIndexScan.Op;
import io.sirix.spec.Verifies;
import jdk.incubator.vector.LongVector;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The match word of 64 projection values allocates nothing on a processor with 128-bit vectors
 * (CONV-311, clause 4). Runs in the lane {@code narrowVectorColumnAllocationTest} only.
 */
@Verifies("CONV-311")
final class NarrowVectorMatchWordAllocationTest {

  private static final int WORD = 64;
  private static final int OPERATIONS = 2048;

  @ParameterizedTest
  @EnumSource(
      names = {"GT", "LT", "GE", "LE", "EQ", "NE", "BETWEEN_GT_LT", "BETWEEN_GT_LE", "BETWEEN_GE_LT", "BETWEEN_GE_LE"})
  void aMatchWordAllocatesNothing(final Op op) throws Exception {
    assertEquals(128, LongVector.SPECIES_PREFERRED.vectorBitSize(), "this test needs a JVM with 16-byte vectors");
    final long[] values = new Random(1482L).longs(WORD, -20L, 20L).toArray();
    final int[] ids = new Random(1482L).ints(WORD, 0, 8).toArray();
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment lane = arena.allocate((long) WORD * Long.BYTES, 64);
      lane.copyFrom(MemorySegment.ofArray(values));
      final long expected = word(values, lane, ids, op);
      ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, op + " with 16-byte vectors", OPERATIONS, 3,
          new ZeroAllocationBudget.Workload() {
            @Override
            public long run(final int operations, final int plantedObjects) {
              long matched = 0L;
              for (int i = 0; i < operations; i++) {
                if (word(values, lane, ids, op) == expected) {
                  matched++;
                }
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return matched;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals(operations, result, "every call must give the same answer");
            }
          });
    }
  }

  private static long word(final long[] values, final MemorySegment lane, final int[] ids, final Op op) {
    return ProjectionVectorKernels.compareWord(values, 0, op, -5L, 7L)
        ^ ProjectionVectorKernels.compareWordLane(lane, 0L, op, -3L, 9L)
        ^ ProjectionVectorKernels.equalsIdWord(ids, 0, 5);
  }
}
