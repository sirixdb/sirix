/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorOperators;

/**
 * The smallest and the largest lane of a vector, without an object in compiled code.
 *
 * <p>
 * {@code reduceLanes(MIN)} over longs is compiled with AVX-512. With AVX2 HotSpot calls the
 * library's fallback and boxes the vector for it, once per kernel call. Reading a lane is compiled
 * at every width, provided its index is a constant: the caller passes the lane count of its
 * species, and two lanes are read twice. Each method is one expression without a helper, because a
 * vector passed to a method that HotSpot does not inline is boxed as well.
 */
final class LaneExtremes {

  private LaneExtremes() {}

  static long min(final LongVector v, final int lanes) {
    return lanes >= 8
        ? v.reduceLanes(VectorOperators.MIN)
        : Math.min(Math.min(v.lane(0), v.lane(1)), Math.min(v.lane(2 & lanes - 1), v.lane(3 & lanes - 1)));
  }

  static long max(final LongVector v, final int lanes) {
    return lanes >= 8
        ? v.reduceLanes(VectorOperators.MAX)
        : Math.max(Math.max(v.lane(0), v.lane(1)), Math.max(v.lane(2 & lanes - 1), v.lane(3 & lanes - 1)));
  }
}
