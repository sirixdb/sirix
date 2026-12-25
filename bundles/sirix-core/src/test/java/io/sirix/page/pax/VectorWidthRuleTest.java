/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.spec.Verifies;
import jdk.incubator.vector.LongVector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Which kernels take the processor's vectors (CONV-311, clauses 1 and 2). */
@Verifies("CONV-311")
final class VectorWidthRuleTest {

  private static final int LONG_RANGE = 1 << 10;

  @BeforeEach
  void takeTheVectorPath() {
    BitUnpackSimd.setWarmupRemainingForTesting(0);
  }

  @AfterEach
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  @ParameterizedTest
  @CsvSource({"64, false", "128, false", "255, false", "256, true", "512, true"})
  void vectorsAreWideFrom256Bits(final int bits, final boolean wide) {
    assertEquals(wide, ColumnLoad.isWide(bits));
  }

  @Test
  void theDecisionFollowsThePreferredSpecies() {
    assertEquals(LongVector.SPECIES_PREFERRED.vectorBitSize() >= 256, ColumnLoad.WIDE_VECTORS);
  }

  @Test
  @DisplayName("a kernel over packed values takes vectors only where they are wide")
  void packedValuesNeedWideVectors() {
    assertEquals(LongVector.SPECIES_PREFERRED.vectorBitSize() >= 256, BitUnpackSimd.vectorProfitable(LONG_RANGE));
  }

  @Test
  @DisplayName("a kernel over plain values takes the vectors of every processor")
  void plainValuesTakeEveryWidth() {
    assertTrue(BitUnpackSimd.plainVectorProfitable(LONG_RANGE));
  }

  @Test
  void aShortRangeTakesTheLoopAtEveryWidth() {
    assertFalse(BitUnpackSimd.plainVectorProfitable(BitUnpackSimd.MIN_VECTOR_RANGE - 1));
    assertTrue(BitUnpackSimd.plainVectorProfitable(BitUnpackSimd.MIN_VECTOR_RANGE));
    assertFalse(BitUnpackSimd.vectorProfitable(BitUnpackSimd.MIN_VECTOR_RANGE - 1));
  }

  @Test
  void aColdProcessTakesTheLoopUntilTheWarmUpIsSpent() {
    BitUnpackSimd.setWarmupRemainingForTesting(LONG_RANGE + 1);
    assertFalse(BitUnpackSimd.plainVectorProfitable(LONG_RANGE));
    assertFalse(BitUnpackSimd.plainVectorProfitable(LONG_RANGE));
    assertTrue(BitUnpackSimd.plainVectorProfitable(LONG_RANGE));
  }
}
