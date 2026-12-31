/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.index.aggregate;

import com.sun.management.ThreadMXBean;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-605: a point read that asks for no extremum takes the totals of a part of one chunk where the
 * chunk is stored. It neither copies the chunk nor allocates for it, whatever it finds there.
 */
@Isolated
final class TemporalAggregateLentReadAllocationTest {
  private static final List<Lane> LANES = List.of(new Lane(true, true));
  private static final int READS = 2_000;
  private static final int ROUNDS = 40;
  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  @ParameterizedTest(name = "checkpoint {0}, coordinate {1}: {2} records")
  @CsvSource({"true, 9, 0", "true, 10, 1", "true, 15, 2", "true, 40, 0", "false, 9, 0", "false, 10, 1", "false, 15, 2",
      "false, 40, 0"})
  @Verifies("FMT-605")
  void totalsOfALentChunkAreReadInPlace(final boolean checkpoint, final long point, final long records) {
    assertReadInPlace(
        TemporalAggregatePartImage.of(8, LANES,
            List.of(new Change(10, 20, List.of(7L), 1), new Change(12, 40, List.of(9L), 1)), checkpoint).encode(),
        point, records);
  }

  /** A checkpoint whose records are all gone. */
  @Test
  @Verifies("FMT-605")
  void aPartWithoutContentIsReadInPlace() {
    assertReadInPlace(TemporalAggregatePartFormatConformanceTest.parts(8, LANES).builder().encode(true), 15, 0);
  }

  private static void assertReadInPlace(final byte[] stored, final long point, final long records) {
    final TemporalAggregateParts parts = TemporalAggregatePartFormatConformanceTest.parts(8, LANES);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment lent = arena.allocate(stored.length, Long.BYTES);
      MemorySegment.copy(stored, 0, lent, ValueLayout.JAVA_BYTE, 0, stored.length);
      final TemporalAggregateParts.PointReader reader = parts.reader(new Leaf(stored, lent));
      final long[] ids = {1};
      // The least of many rounds: the first ones also load classes and compile.
      long totals = Long.MAX_VALUE;
      long extrema = Long.MAX_VALUE;
      for (int round = 0; round < ROUNDS; round++) {
        totals = Math.min(totals, allocated(reader, ids, point, 0, records));
        extrema = Math.min(extrema, allocated(reader, ids, point, 1, records));
      }
      assertEquals(0, totals, "bytes allocated by " + READS + " reads of totals");
      assertTrue(extrema >= (long) READS * stored.length, "the measurement sees a copied chunk: " + extrema);
    }
  }

  private static long allocated(final TemporalAggregateParts.PointReader reader, final long[] ids, final long point,
      final long extremes, final long records) {
    long found = 0;
    final long before = THREADS.getCurrentThreadAllocatedBytes();
    for (int read = 0; read < READS; read++) {
      found += reader.point(ids, point, null, 1, 1, extremes).count();
    }
    final long bytes = THREADS.getCurrentThreadAllocatedBytes() - before;
    assertEquals(records * READS, found);
    return bytes;
  }

  /**
   * A leaf that keeps its content: it lends its bytes, and copies them for a read that wants a copy.
   */
  private record Leaf(byte[] stored, MemorySegment lent) implements TemporalAggregateParts.LendingStore {
    @Override
    public byte[] read(final long part, final int chunk) {
      return stored.clone();
    }

    @Override
    public MemorySegment lend(final long part) {
      return lent;
    }

    @Override
    public boolean lentIsStored() {
      return true;
    }
  }
}
