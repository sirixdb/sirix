/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * What a commit does for a column in the packed forms, written as a writer of the product would do it: look whether the
 * column has the form, and pack it. {@link GapCosts} counts it beside the encoding of the page there is today.
 */
final class GapWrites {

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long BYTES = 0x0101_0101_0101_0101L;
  private static final long HIGH = 0x8080_8080_8080_8080L;
  private static final int MOST_RUNS = 7;

  /** The letters of the texts behind the common start; a bit for each. */
  long low;
  long high;
  private static final long GATHER = 0x0102_0408_1020_4080L;

  int common;
  int width;
  private final long[] start = new long[MOST_RUNS];
  private final long[] step = new long[MOST_RUNS];
  private int runs;
  private final byte[] seen = new byte[256];
  private long first;

  /**
   * Whether texts of one length have at most 64 different letters behind what all start with. Prose is given up at
   * its first text of another length.
   */
  boolean fits(final byte[] texts, final int[] starts, final int count) {
    final int length = starts[1] - starts[0];
    int same = length;
    for (int i = 1; i < count; i++) {
      if (starts[i + 1] - starts[i] != length) {
        return false;
      }
      final int mismatch = Arrays.mismatch(texts, starts[i], starts[i] + same, texts, starts[0], starts[0] + same);
      if (mismatch >= 0) {
        same = mismatch;
      }
    }
    common = same;
    final byte[] letterSeen = seen;
    Arrays.fill(letterSeen, (byte) 0);
    for (int i = 0; i < count; i++) {
      final int end = starts[i + 1];
      for (int at = starts[i] + same; at < end; at++) {
        letterSeen[texts[at] & 0xFF] = 1;
      }
    }
    for (int at = 128; at < 256; at += Long.BYTES) {
      if ((long) LONG.get(letterSeen, at) != 0) {
        return false;
      }
    }
    long l = 0;
    long h = 0;
    for (int at = 0; at < 64; at += Long.BYTES) {
      // The product gathers the lowest bits of eight bytes in the highest byte.
      l |= ((long) LONG.get(letterSeen, at) * GATHER >>> 56) << at;
      h |= ((long) LONG.get(letterSeen, at + 64) * GATHER >>> 56) << at;
    }
    if ((l | h) == 0) {
      // All texts are one; any alphabet will do.
      l = 1;
    }
    low = l;
    high = h;
    final int letters = Long.bitCount(l) + Long.bitCount(h);
    width = Math.max(1, GapColumn.width(letters - 1L));
    // Few texts can have letters with many gaps between them; one more bit for each closes them.
    for (; width <= 6; width++) {
      fillGaps((1 << width) - Long.bitCount(low) - Long.bitCount(high));
      if (runs()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Take the letters between two runs into the alphabet, the smallest gap first, as long as the codes keep their
   * width. A read is cheaper with fewer runs.
   */
  private void fillGaps(final int free) {
    int left = free;
    while (true) {
      int smallest = left + 1;
      int behind = 0;
      int last = -1;
      for (int letter = next(0); letter < 128; letter = next(letter + 1)) {
        if (last >= 0 && letter > last + 1 && letter - last - 1 < smallest) {
          smallest = letter - last - 1;
          behind = last;
        }
        last = letter;
      }
      if (smallest > left) {
        return;
      }
      for (int letter = behind + 1; letter <= behind + smallest; letter++) {
        if (letter < 64) {
          low |= 1L << letter;
        } else {
          high |= 1L << letter;
        }
      }
      left -= smallest;
    }
  }

  /** Where the runs of letters start, as {@link GapReads.Letters} has them. */
  private boolean runs() {
    runs = 0;
    int code = 0;
    int last = -1;
    for (int letter = next(0); letter < 128; letter = next(letter + 1), code++) {
      if (last < 0) {
        first = letter;
      } else if (letter != last + 1) {
        if (runs == MOST_RUNS) {
          return false;
        }
        // A letter is below 128 and a start is above 0, so the high bit of its byte is set from this letter on.
        start[runs] = BYTES * (0x80 - letter);
        step[runs++] = letter - last - 1;
      }
      last = letter;
    }
    return true;
  }

  private int next(final int from) {
    if (from < 64) {
      final long left = low >>> from;
      if (left != 0) {
        return from + Long.numberOfTrailingZeros(left);
      }
    }
    final int upper = Math.max(0, from - 64);
    final long left = upper < 64 ? high >>> upper : 0;
    return left == 0 ? 128 : 64 + upper + Long.numberOfTrailingZeros(left);
  }

  private long codes(final long letters) {
    long codes = letters - BYTES * first;
    for (int run = 0; run < runs; run++) {
      codes -= ((letters + start[run] & HIGH) >>> 7) * step[run];
    }
    return codes;
  }

  /**
   * Pack the letters. Each text starts at a whole byte. {@code target} has eight more bytes than they need, and
   * {@code texts} has eight behind the last one.
   *
   * @return the bytes of all
   */
  int pack(final byte[] texts, final int[] starts, final int count, final byte[] target) {
    final long quarters = 0x0001_0001_0001_0001L * ((1L << width) - 1);
    final long twos = 0x0000_0001_0000_0001L * ((1L << 2 * width) - 1);
    final long fours = (1L << 4 * width) - 1;
    final int one = Byte.SIZE - width;
    final int two = 2 * one;
    final int four = 4 * one;
    final int w = width;
    final long lowest = BYTES * first;
    // With one step or none, and that is nearly every column, all of it stays in registers.
    final boolean single = runs <= 1;
    final long from = runs == 0 ? 0 : start[0];
    final long less = runs == 0 ? 0 : step[0];
    final int letters = starts[1] - starts[0] - common;
    final int bytes = GapReads.packedBytes(letters, w);
    int out = 0;
    for (int i = 0; i < count; i++, out += bytes) {
      int at = starts[i] + common;
      final int end = starts[i + 1];
      int to = out;
      for (; at < end; at += Long.BYTES, to += w) {
        // The letters behind the end belong to the next text or are zeros of the buffer; the first letter has code 0.
        long eight = (long) LONG.get(texts, at);
        final int left = end - at;
        if (left < Long.BYTES) {
          final long own = (1L << (left << 3)) - 1;
          eight = eight & own | lowest & ~own;
        }
        long codes = single ? eight - lowest - ((eight + from & HIGH) >>> 7) * less : codes(eight);
        codes = codes & quarters | codes >>> one & quarters << w;
        codes = codes & twos | codes >>> two & twos << 2 * w;
        codes = codes & fours | codes >>> four & fours << 4 * w;
        LONG.set(target, to, codes);
      }
    }
    return out;
  }
}
