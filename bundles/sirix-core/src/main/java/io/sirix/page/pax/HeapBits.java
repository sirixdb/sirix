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
   * One value of 0..64 bits, at any bit offset: addressed by bit so that columns of different widths
   * can share one row.
   *
   * <p>
   * One unaligned load serves every value that starts at least eight bytes before the end of the
   * array. The padding above a value that ends in the last bytes may be missing; its own bits may
   * not.
   *
   * @throws IndexOutOfBoundsException if the value does not lie inside the array
   */
  public static long decodeAt(final byte[] packed, final long bitOffset, final int bitWidth) {
    // Compared as a long: a negative or a huge offset must not wrap into the array.
    final long firstByte = bitOffset >>> 3;
    if (firstByte < packed.length - (Long.BYTES - 1)) {
      final int at = (int) firstByte;
      final int shift = (int) (bitOffset & 7L);
      long value = (long) LONG_LE.get(packed, at) >>> shift;
      if (bitWidth > 64 - shift) {
        value |= (packed[at + 8] & 0xFFL) << (64 - shift);
      }
      return value & maskFor(bitWidth);
    }
    requireInside(packed, bitOffset, bitWidth);
    // A value that starts in the last seven bytes ends in them, or it is empty.
    return wordAt(packed, (int) firstByte) >>> (bitOffset & 7L) & maskFor(bitWidth);
  }

  /**
   * Appends values of 0..64 bits without gaps, in the form {@link #decodeAt(byte[], long, int)}
   * reads. It collects the bits of 64 at a time and stores them as one word, so a narrow value costs
   * a few instructions and no access to the array. {@link #finish()} stores the last incomplete word.
   */
  public static final class Appender {
    private final byte[] packed;
    private int at;
    private long word;
    /** Bits of {@link #word} in use, 0..63. */
    private int used;

    /** The bytes from {@code firstByte} on take the values; what they hold before is replaced. */
    public Appender(final byte[] packed, final int firstByte) {
      Objects.checkFromIndexSize(firstByte, 0, packed.length);
      this.packed = packed;
      at = firstByte;
    }

    /**
     * Appends the low {@code bitWidth} bits of a value.
     *
     * @throws IllegalArgumentException if the width is not 0..64
     * @throws IndexOutOfBoundsException if a full word does not fit into the array
     */
    public Appender append(final long value, final int bitWidth) {
      if (bitWidth < 0 || bitWidth > 64) {
        throw new IllegalArgumentException("Bit width must be 0..64: " + bitWidth);
      }
      final long bits = value & maskFor(bitWidth);
      final int start = used;
      word |= bits << start;
      final int end = start + bitWidth;
      if (end < 64) {
        used = end;
        return this;
      }
      LONG_LE.set(packed, at, word);
      at += Long.BYTES;
      used = end - 64;
      // Two shifts, because Java takes a shift by 64 as a shift by 0.
      word = bits >>> 1 >>> (63 - start);
      return this;
    }

    /**
     * Stores the bits that do not fill a word. The unused bits of the last byte are zero.
     *
     * @throws IndexOutOfBoundsException if they do not fit into the array
     */
    public void finish() {
      for (; used > 0; used -= Byte.SIZE) {
        packed[at++] = (byte) word;
        word >>>= Byte.SIZE;
      }
      used = 0;
    }
  }

  /**
   * How many of {@code count} values are at most {@code bound}. The values lie next to each other, as
   * {@link #decodeAt(byte[], long, int)} reads them, and must ascend; all comparisons are unsigned.
   *
   * @throws IllegalArgumentException if the width is not 0..64 or the count is negative
   * @throws IndexOutOfBoundsException if the values do not lie inside the array
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  public static int countThrough(final byte[] packed, final long bitOffset, final int bitWidth, final int count,
      final long bound) {
    if (bitWidth < 0 || bitWidth > 64 || count < 0) {
      throw new IllegalArgumentException("Invalid packed column: " + count + " values of " + bitWidth + " bits");
    }
    final long size = (long) count * bitWidth;
    final long lastOffset = ((long) packed.length << 3) - size;
    if (bitOffset < 0 || bitOffset > lastOffset) {
      throw new IndexOutOfBoundsException(
          "Packed column at bit " + bitOffset + " of " + size + " bits exceeds " + packed.length + " bytes");
    }
    int low = 0;
    int high = count;
    if (bitWidth < 58 && lastOffset - bitOffset > 56) {
      // Every value lies in the eight bytes that start with its first one, and with more than 56 bits
      // behind the last value these lie in the array.
      final long mask = maskFor(bitWidth);
      while (low < high) {
        final int middle = (low + high) >>> 1;
        final long offset = bitOffset + (long) middle * bitWidth;
        final long value = (long) LONG_LE.get(packed, (int) (offset >>> 3)) >>> (offset & 7L) & mask;
        if (Long.compareUnsigned(value, bound) <= 0) {
          low = middle + 1;
        } else {
          high = middle;
        }
      }
      return low;
    }
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (Long.compareUnsigned(decodeAt(packed, bitOffset + (long) middle * bitWidth, bitWidth), bound) <= 0) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  /**
   * The little-endian word at {@code position}, of which the bytes behind the end of the array are
   * zero, all eight of them if the position is there too. In an array of eight bytes or more that is
   * at most one load.
   */
  public static long wordAt(final byte[] in, final int position) {
    final int last = in.length - Long.BYTES;
    if (position <= last) {
      return (long) LONG_LE.get(in, position);
    }
    if (last >= 0) {
      return position < in.length
          ? (long) LONG_LE.get(in, last) >>> (position - last) * Byte.SIZE
          : 0L;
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
    Objects.checkFromIndexSize(offset, ((long) count * bitWidth + 7L) >>> 3, packed.length);
  }

  private static void requireInside(final byte[] packed, final long bitOffset, final int bitWidth) {
    if (bitOffset < 0 || bitOffset > ((long) packed.length << 3) - bitWidth) {
      throw new IndexOutOfBoundsException(
          "Packed value at bit " + bitOffset + " of width " + bitWidth + " exceeds " + packed.length + " bytes");
    }
  }
}
