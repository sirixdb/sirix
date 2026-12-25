/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.List;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorSpecies;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The extreme of a vector is found whichever lane holds it, over the whole range of a long and at
 * the vector width of every processor, whatever this one has.
 */
final class LaneExtremesTest {

  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, Long.MIN_VALUE + 1L, -1L, 0L, 1L, Long.MAX_VALUE - 1L, Long.MAX_VALUE})
  void everyLaneCanHoldTheExtreme(final long extreme) {
    for (final VectorSpecies<Long> species : List.of(LongVector.SPECIES_128, LongVector.SPECIES_256,
        LongVector.SPECIES_512)) {
      final long[] lanes = new long[species.length()];
      for (int lane = 0; lane < lanes.length; lane++) {
        Arrays.fill(lanes, Long.MAX_VALUE);
        lanes[lane] = extreme;
        assertEquals(extreme, LaneExtremes.min(LongVector.fromArray(species, lanes, 0), lanes.length),
            species + " smallest in lane " + lane);
        Arrays.fill(lanes, Long.MIN_VALUE);
        lanes[lane] = extreme;
        assertEquals(extreme, LaneExtremes.max(LongVector.fromArray(species, lanes, 0), lanes.length),
            species + " largest in lane " + lane);
      }
    }
  }
}
