/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/**
 * The aggregate of a delta-encoded column refuses an output without room for sum, minimum and
 * maximum.
 */
final class NumberRegionAggregateOutputTest {

  @Test
  void anOutputWithoutThreeSlotsIsRefused() {
    final FilteredAggregateFixture column = FilteredAggregateFixture.perTag(LongStream.range(0, 100).toArray(), 7, 0L);
    for (final long[] out : new long[][] {null, new long[0], new long[2]}) {
      assertThrows(IllegalArgumentException.class,
          () -> NumberRegionDeltaSimd.aggregateRange(column.payload, column.header, 0, 100, out));
    }
  }
}
