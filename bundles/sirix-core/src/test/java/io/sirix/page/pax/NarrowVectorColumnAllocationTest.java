/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The kernels over packed columns allocate nothing on a processor with 128-bit vectors (CONV-311,
 * clause 4). There they take their loops, so nothing may reach the Vector API's Java code. Runs in the
 * lane {@code narrowVectorColumnAllocationTest} only: with wide vectors the contract is another one.
 */
@Verifies("CONV-311")
final class NarrowVectorColumnAllocationTest {

  private static final int VALUES = 200;
  private static final int WIDTH = 12;
  private static final int OPERATIONS = 512;

  private enum Kernel {
    COUNT_NUMBERS, SUM_NUMBERS, SELECT_NUMBERS, COUNT_DECIMALS, COUNT_REAL_DOUBLES, COUNT_DICTIONARY_ID,
    COUNT_DICTIONARY_SET, SELECT_DICTIONARY_ID, DECODE_ORDINALS
  }

  @BeforeEach
  void takeTheVectorPath() {
    assertEquals(128, LongVector.SPECIES_PREFERRED.vectorBitSize(), "this test needs a JVM with 16-byte vectors");
    BitUnpackSimd.setWarmupRemainingForTesting(0);
  }

  @AfterEach
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  @ParameterizedTest
  @EnumSource(Kernel.class)
  void packedColumnsAllocateNothing(final Kernel kernel) throws Exception {
    try (Arena arena = Arena.ofConfined()) {
      final LongSupplier call = call(kernel, arena);
      final long expected = call.getAsLong();
      ZeroAllocationBudget.assertAllocatesNothing(Lane.DRAINED_TOP_TIER, kernel + " with 16-byte vectors", OPERATIONS, 3,
          new ZeroAllocationBudget.Workload() {
            @Override
            public long run(final int operations, final int plantedObjects) {
              long matched = 0L;
              for (int i = 0; i < operations; i++) {
                if (call.getAsLong() == expected) {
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

  /** The kernel over {@value #VALUES} random values. Any bytes are a valid packed column. */
  private static LongSupplier call(final Kernel kernel, final Arena arena) {
    final byte[] bytes = new byte[VALUES * WIDTH / Byte.SIZE + 64];
    new Random(1482L).nextBytes(bytes);
    final MemorySegment payload = arena.allocate(bytes.length, 64);
    payload.copyFrom(MemorySegment.ofArray(bytes));
    final NumberRegion.Header numbers = new NumberRegion.Header();
    numbers.encodingKind = NumberRegion.ENC_BIT_PACKED_ZM;
    numbers.count = VALUES;
    numbers.valueBitWidth = WIDTH;
    final int dictionaryWidth = 6;
    final long[] aggregate = new long[3];
    final int[] selection = new int[VALUES];
    final long[] rows = new long[VALUES / Long.SIZE + 1];
    final long[] idSet = {0x0123_4567_89AB_CDEFL};
    return switch (kernel) {
      case COUNT_NUMBERS -> () -> NumberRegionSimd.countMatchingRange(payload, numbers, 0, VALUES, VectorOperators.GE,
          1000L, VectorOperators.LE, 3000L);
      case SUM_NUMBERS -> () -> NumberRegionSimd.aggregateRange(payload, numbers, 0, VALUES, aggregate)
          ? aggregate[0]
          : -1L;
      case SELECT_NUMBERS -> () -> NumberRegionSimd.selectMatching(payload, numbers, 0, VALUES, VectorOperators.GE,
          1000L, VectorOperators.LE, 3000L, selection);
      case COUNT_DECIMALS -> decimals(arena, DoubleRegion.ENC_ALP);
      case COUNT_REAL_DOUBLES -> decimals(arena, DoubleRegion.ENC_ALP_RD);
      case COUNT_DICTIONARY_ID -> () -> StringRegionSimd.countDictId(payload, 0, dictionaryWidth, 0, VALUES, 5);
      case COUNT_DICTIONARY_SET -> () -> StringRegionSimd.countDictIdSet(payload, 0, dictionaryWidth, 0, VALUES, idSet,
          1 << dictionaryWidth);
      case SELECT_DICTIONARY_ID -> () -> StringRegionSimd.selectDictIdInto(payload, 0, dictionaryWidth, 0, VALUES, 5,
          rows);
      case DECODE_ORDINALS -> {
        final RecordOrdinalRegion.Header ordinals = new RecordOrdinalRegion.Header();
        ordinals.okCount = VALUES;
        ordinals.recordCount = 1 << Byte.SIZE;
        ordinals.bitWidth = Byte.SIZE;
        ordinals.mask = BitUnpackSimd.maskFor(Byte.SIZE);
        final long[] out = new long[VALUES];
        yield () -> RecordOrdinalRegion.decodeOrdinalsInto(payload, ordinals, out) + out[VALUES - 1];
      }
    };
  }

  private static LongSupplier decimals(final Arena arena, final byte encoding) {
    final Random random = new Random(1482L);
    final double[] values = new double[VALUES];
    Arrays.setAll(values, i -> encoding == DoubleRegion.ENC_ALP
        ? random.nextInt(1_000_000) / 100.0
        : StrictMath.sqrt(random.nextDouble() * 1e6));
    final int[] ordinals = new int[VALUES];
    Arrays.setAll(ordinals, i -> i);
    final byte[] encoded = DoubleRegion.encode(values, new int[VALUES], ordinals, VALUES, NumberRegion.TAG_KIND_NAME);
    final MemorySegment payload = arena.allocate(encoded.length + 64L, 64);
    payload.asSlice(0, encoded.length).copyFrom(MemorySegment.ofArray(encoded));
    final DoubleRegion.Header header = new DoubleRegion.Header().parseInto(payload);
    assertEquals(encoding, header.tagEnc[0], "the encoder chose another encoding");
    return () -> DoubleRegionSimd.countTagRange(payload, header, 0, 100.0, 5000.0);
  }
}
