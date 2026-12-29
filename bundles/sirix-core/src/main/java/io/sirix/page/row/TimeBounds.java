/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

/**
 * Turns a text into a bound for the numbers of a class of times (FMT-274, rule 5). The numbers of a
 * class have the order of their texts, and all texts of a class have one length, so every text,
 * also one that is no time at all, has a place among them. It is found by halving the range of the
 * class, once for each text and class of a scan.
 */
public final class TimeBounds {

  private TimeBounds() {}

  /**
   * The smallest number of the class whose text is not below a text.
   *
   * @param text its bytes; texts are ordered by bytes without sign, which is the order of the code
   *        points in UTF-8
   * @param orAbove false to leave out the number whose text is this one
   * @return the number, or one more than the largest number of the class
   */
  public static long firstFrom(final byte[] text, final int timeClass, final boolean orAbove) {
    final byte[] time = new byte[TimestampText.MAX_LENGTH];
    final int length = TimestampText.length(timeClass);
    long low = 0;
    long high = TimestampText.times(timeClass);
    final long end = high;
    while (low < high) {
      final long middle = low + high >>> 1;
      TimestampText.write(TimestampText.time(middle, timeClass), timeClass, time, 0);
      final int order = Arrays.compareUnsigned(time, 0, length, text, 0, text.length);
      if (order < 0 || order == 0 && !orAbove) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low == end
        ? TimestampText.time(end - 1, timeClass) + 1
        : TimestampText.time(low, timeClass);
  }
}
