/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Decimal numbers of FMT-219, tag 5, that a row page keeps as a number of 64 bits and a scale (FMT-262): the tag, the
 * number of bytes of the unscaled number, these from the highest on and no more than it needs, and the scale.
 */
final class DecimalBytes {

  static final int MOST_SCALE = 63;
  /** The bytes of the largest one. */
  static final int MOST_LENGTH = 3 + Long.BYTES;

  private static final byte TAG = 5;

  private DecimalBytes() {}

  /** Whether these bytes, which are a number of FMT-219, are such a decimal number in its shortest form. */
  static boolean isDecimal(final MemorySegment bytes, final long at, final int length) {
    if (length < 4 || length > MOST_LENGTH || bytes.get(ValueLayout.JAVA_BYTE, at) != TAG
        || bytes.get(ValueLayout.JAVA_BYTE, at + 1) != length - 3) {
      return false;
    }
    // The scale is stored with its sign in the lowest bit, and one byte holds it up to 63.
    final byte scale = bytes.get(ValueLayout.JAVA_BYTE, at + length - 1);
    if (scale < 0 || (scale & 1) != 0) {
      return false;
    }
    final byte highest = bytes.get(ValueLayout.JAVA_BYTE, at + 2);
    return length == 4 || highest != bytes.get(ValueLayout.JAVA_BYTE, at + 3) >> 7;
  }

  static int scale(final MemorySegment bytes, final long at, final int length) {
    return bytes.get(ValueLayout.JAVA_BYTE, at + length - 1) >>> 1;
  }

  static long unscaled(final MemorySegment bytes, final long at, final int length) {
    long number = bytes.get(ValueLayout.JAVA_BYTE, at + 2);
    for (int i = 3; i < length - 1; i++) {
      number = number << Byte.SIZE | bytes.get(ValueLayout.JAVA_BYTE, at + i) & 0xFF;
    }
    return number;
  }

  /**
   * Write the bytes of a decimal number, at most {@link #MOST_LENGTH}.
   *
   * @return how many
   */
  static int write(final long unscaled, final int scale, final byte[] target, final int from) {
    // One bit more than the number needs without its sign.
    final int bits = Long.SIZE + 1 - Long.numberOfLeadingZeros(unscaled ^ unscaled >> 63);
    final int size = bits + 7 >>> 3;
    target[from] = TAG;
    target[from + 1] = (byte) size;
    long rest = unscaled;
    for (int i = from + 1 + size; i > from + 1; i--, rest >>= Byte.SIZE) {
      target[i] = (byte) rest;
    }
    target[from + 2 + size] = (byte) (scale << 1);
    return size + 3;
  }
}
