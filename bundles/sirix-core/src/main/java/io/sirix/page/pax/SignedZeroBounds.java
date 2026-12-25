/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

/**
 * Tells when the double kernels cannot decide a filter at zero (QRY-904).
 *
 * <p>
 * The query language orders {@code -0.0} below {@code 0.0} ({@link Double#compare}); the kernels of
 * {@link DoubleRegionSimd} compare with {@code >=} and {@code <=}, which equate them. Whoever
 * filters a double column by an interval asks here first.
 */
public final class SignedZeroBounds {

  private SignedZeroBounds() {}

  /**
   * Whether the interval separates negative zero from zero while the tag may store both.
   *
   * <p>
   * That can happen for exactly two bounds: a lower bound of {@code 0.0}, which must exclude
   * {@code -0.0}, and the upper bound just below zero that {@code < 0.0} folds to, which must include
   * it. A tag whose bounds lie on one side of zero holds neither, and an ALP tag without exceptions
   * decodes integers, which are never {@code -0.0}.
   *
   * @param h the parsed column
   * @param tag index of the field in {@code h}
   * @param lo inclusive lower bound
   * @param hi inclusive upper bound
   * @return {@code true} when the records have to decide the tag
   */
  public static boolean undecided(final DoubleRegion.Header h, final int tag, final double lo, final double hi) {
    if (lo != 0.0d && hi != -Double.MIN_VALUE) {
      return false;
    }
    if (h.tagMin[tag] > 0.0d || h.tagMax[tag] < 0.0d) {
      return false;
    }
    return h.tagEnc[tag] != DoubleRegion.ENC_ALP || h.alpExceptionCount[tag] != 0;
  }
}
