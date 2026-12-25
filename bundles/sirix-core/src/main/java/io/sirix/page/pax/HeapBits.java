package io.sirix.page.pax;

import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Bit fields of 0 to 64 bits next to each other in heap arrays: append, read one, search a column.
 * The form is that of the packed columns {@link BitUnpackSimd} reads from memory segments. These
 * functions decode single values, so they need no vectors and no warm-up.
 */
public final class HeapBits {
  private static final VarHandle HEAP_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private HeapBits() {}

  /**
   * One value of 0..64 bits out of a heap array, at any bit offset: the same little-endian,
   * least-significant-bit-first form as
   * {@link BitUnpackSimd#decodeAt(MemorySegment, long, int, long, int)}, addressed by bit so that
   * columns of different widths can share one row.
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
      long value = (long) HEAP_LONG.get(packed, at) >>> shift;
      if (bitWidth > 64 - shift) {
        value |= (packed[at + 8] & 0xFFL) << (64 - shift);
      }
      return value & BitUnpackSimd.maskFor(bitWidth);
    }
    return decodeTail(packed, bitOffset, bitWidth);
  }

  /** A value that starts in the last seven bytes, and therefore ends in them, or an empty one. */
  private static long decodeTail(final byte[] packed, final long bitOffset, final int bitWidth) {
    requireInside(packed, bitOffset, bitWidth);
    final int last = packed.length - Long.BYTES;
    if (last > -1) {
      final long shift = bitOffset - ((long) last << 3);
      // Only an empty value may start at the end of the array, 64 bits after the last word starts.
      return (long) HEAP_LONG.get(packed, last) >>> shift & BitUnpackSimd.maskFor(bitWidth);
    }
    return decodeShort(packed, bitOffset, bitWidth);
  }

  /** A value of an array that is shorter than one word. */
  private static long decodeShort(final byte[] packed, final long bitOffset, final int bitWidth) {
    long word = 0L;
    for (int at = 0; at < packed.length; at++) {
      word |= (packed[at] & 0xFFL) << (at << 3);
    }
    return word >>> bitOffset & BitUnpackSimd.maskFor(bitWidth);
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
      final long bits = value & BitUnpackSimd.maskFor(bitWidth);
      final int start = used;
      word |= bits << start;
      final int end = start + bitWidth;
      if (end < 64) {
        used = end;
        return this;
      }
      HEAP_LONG.set(packed, at, word);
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
      final long mask = BitUnpackSimd.maskFor(bitWidth);
      while (low < high) {
        final int middle = (low + high) >>> 1;
        final long offset = bitOffset + (long) middle * bitWidth;
        final long value = (long) HEAP_LONG.get(packed, (int) (offset >>> 3)) >>> (offset & 7L) & mask;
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

  private static void requireInside(final byte[] packed, final long bitOffset, final int bitWidth) {
    if (bitOffset < 0 || bitOffset > ((long) packed.length << 3) - bitWidth) {
      throw new IndexOutOfBoundsException(
          "Packed value at bit " + bitOffset + " of width " + bitWidth + " exceeds " + packed.length + " bytes");
    }
  }
}
