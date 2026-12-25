/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

/**
 * Bit-packed values of 0 to 64 bits in heap arrays: value {@code i} of a run of {@code w}-bit
 * values is at bit {@code i * w}, least significant bit first, which is the layout
 * {@link BitUnpackSimd} reads from page memory.
 *
 * <p>
 * A class of its own for two reasons. The kernels of {@link BitUnpackSimd} read native memory only;
 * heap segments would make their access polymorphic for every scan. And the first use of that class
 * starts the Vector API, some 30 ms in a new process, which nothing here needs: this class must not
 * refer to it.
 */
public final class HeapBits {
  /** Widest value of which one 8-byte load always holds two, whatever bit the first one starts at. */
  private static final int WIDEST_PAIR = 28;

  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private HeapBits() {}

  /** Mask of the low {@code bitWidth} bits, for a width of 0 to 64. */
  public static long maskFor(final int bitWidth) {
    return bitWidth >= Long.SIZE
        ? ~0L
        : (1L << bitWidth) - 1L;
  }

  /** Bytes that {@code count} values of {@code bitWidth} bits take, the last one padded. */
  public static int packedBytes(final int count, final int bitWidth) {
    return (int) (((long) count * bitWidth + 7L) >>> 3);
  }

  /**
   * Packs {@code values[from, from + count)} as residuals to {@code base}, of which the low
   * {@code bitWidth} bits are stored.
   *
   * <p>
   * Assigns exactly {@link #packedBytes} bytes, the padding of the last one included, so that a
   * target in use before keeps none of its bits. Width 0 assigns none.
   *
   * @return the offset behind the run
   * @throws IllegalArgumentException if the width is not 0 to 64
   * @throws IndexOutOfBoundsException if a range leaves its array; the target may be written in part
   */
  public static int pack(final byte[] target, final int offset, final long[] values, final int from, final int count,
      final long base, final int bitWidth) {
    checkWidth(bitWidth, Long.SIZE);
    final long mask = maskFor(bitWidth);
    long word = 0L;
    int used = 0;
    int at = offset;
    for (int i = from, end = from + count; i < end; i++) {
      final long value = values[i] - base & mask;
      word |= value << used;
      used += bitWidth;
      if (used >= Long.SIZE) {
        // Whole words: a store for the bytes of each value costs more than everything else here.
        LONG_LE.set(target, at, word);
        at += Long.BYTES;
        used -= Long.SIZE;
        // Shift counts are taken modulo 64: a value that ended on the word boundary leaves nothing.
        word = used == 0
            ? 0L
            : value >>> (bitWidth - used);
      }
    }
    for (; used > 0; used -= Byte.SIZE) {
      target[at++] = (byte) word;
      word >>>= Byte.SIZE;
    }
    return at;
  }

  /**
   * Unpacks {@code count} values of a run into {@code out}, from index {@code from}: the inverse of
   * {@link #pack} with base 0.
   *
   * <p>
   * Values of up to {@value #WIDEST_PAIR} bits come two from each load. Wider ones take a load each,
   * and one more byte where a value of more than 57 bits ends behind it.
   *
   * @param bitWidth bits per value; 0 reads nothing and yields zeros
   * @throws IllegalArgumentException if the width is not 0 to 64
   * @throws IndexOutOfBoundsException if a range leaves its array; nothing is written then
   */
  public static void unpack(final byte[] in, final int inOffset, final int bitWidth, final long[] out, final int from,
      final int count) {
    checkWidth(bitWidth, Long.SIZE);
    Objects.checkFromIndexSize(from, count, out.length);
    checkRun(in, inOffset, bitWidth, count);
    if (bitWidth == 0) {
      Arrays.fill(out, from, from + count, 0L);
      return;
    }
    final long mask = maskFor(bitWidth);
    final int end = from + count;
    int i = from;
    long bit = (long) inOffset << 3;
    if (bitWidth <= WIDEST_PAIR) {
      for (final int pairs = end - 1; i < pairs; i += 2, bit += 2 * bitWidth) {
        final long two = wordAt(in, (int) (bit >>> 3)) >>> (bit & 7L);
        out[i] = two & mask;
        out[i + 1] = two >>> bitWidth & mask;
      }
    }
    for (; i < end; i++, bit += bitWidth) {
      final int position = (int) (bit >>> 3);
      final int shift = (int) (bit & 7L);
      long value = wordAt(in, position) >>> shift;
      if (bitWidth > Long.SIZE - shift) {
        // The shift is at most 7, so what is missing always lies in the one byte after the word.
        value |= (in[position + Long.BYTES] & 0xFFL) << (Long.SIZE - shift);
      }
      out[i] = value & mask;
    }
  }

  /**
   * Unpacks {@code count} values of at most eight bits into one byte each of {@code out}, from index
   * {@code from}, eight values at a time without a loop over them.
   *
   * @param bitWidth bits per value; 0 reads nothing and yields zeros
   * @throws IllegalArgumentException if the width is not 0 to 8
   * @throws IndexOutOfBoundsException if a range leaves its array; nothing is written then
   */
  public static void unpackBytes(final byte[] in, final int inOffset, final int bitWidth, final byte[] out,
      final int from, final int count) {
    checkWidth(bitWidth, Byte.SIZE);
    Objects.checkFromIndexSize(from, count, out.length);
    checkRun(in, inOffset, bitWidth, count);
    if (bitWidth == 0) {
      Arrays.fill(out, from, from + count, (byte) 0);
      return;
    }
    // Eight values lie side by side in the low bits. Halves move apart, then quarters, then values.
    final long fours = maskFor(4 * bitWidth);
    final long twos = maskFor(2 * bitWidth) * 0x0000_0001_0000_0001L;
    final long ones = maskFor(bitWidth) * 0x0001_0001_0001_0001L;
    int position = inOffset;
    int at = from;
    for (int left = count; left > 0; left -= Byte.SIZE, position += bitWidth, at += Byte.SIZE) {
      long word = wordAt(in, position);
      word = word & fours | (word & fours << 4 * bitWidth) << Integer.SIZE - 4 * bitWidth;
      word = word & twos | (word & twos << 2 * bitWidth) << Short.SIZE - 2 * bitWidth;
      word = word & ones | (word & ones << bitWidth) << Byte.SIZE - bitWidth;
      if (left >= Byte.SIZE) {
        LONG_LE.set(out, at, word);
      } else {
        for (int i = 0; i < left; i++, word >>>= Byte.SIZE) {
          out[at + i] = (byte) word;
        }
      }
    }
  }

  /**
   * The little-endian word at {@code position}, of which the bytes behind the end of the array are
   * zero. In an array of eight bytes or more that is one load, also at its end.
   */
  private static long wordAt(final byte[] in, final int position) {
    final int last = in.length - Long.BYTES;
    if (position <= last) {
      return (long) LONG_LE.get(in, position);
    }
    if (last >= 0) {
      return (long) LONG_LE.get(in, last) >>> (position - last) * Byte.SIZE;
    }
    long word = 0L;
    for (int k = in.length - position - 1; k >= 0; k--) {
      word = word << Byte.SIZE | (in[position + k] & 0xFFL);
    }
    return word;
  }

  private static void checkWidth(final int bitWidth, final int widest) {
    if (bitWidth < 0 || bitWidth > widest) {
      throw new IllegalArgumentException("Bit width " + bitWidth + " is not in 0.." + widest);
    }
  }

  private static void checkRun(final byte[] packed, final int offset, final int bitWidth, final int count) {
    Objects.checkFromIndexSize((long) offset, ((long) count * bitWidth + 7L) >>> 3, packed.length);
  }
}
