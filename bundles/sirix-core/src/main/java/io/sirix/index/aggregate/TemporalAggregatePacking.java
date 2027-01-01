package io.sirix.index.aggregate;

import io.sirix.page.pax.HeapBits;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * The numbers around the packed fields of aggregate slots: the numbers of a part, each in its
 * fewest bytes with its length stored apart (FMT-601), the shortest LEB128 numbers of a group head
 * (FMT-602), and an append-only output. The packed fields themselves are those of {@link HeapBits}.
 */
final class TemporalAggregatePacking {
  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  /** A word of a lent chunk, least significant byte first. */
  private static final ValueLayout.OfLong WORD = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  /** The bit of every byte that says that the number goes on. */
  private static final long CONTINUATIONS = 0x8080808080808080L;
  private static final long LOW_HALVES = 0x0F0F0F0F0F0F0F0FL;
  private static final long ONES = 0x0101010101010101L;
  private static final String NOT_SHORTEST = "Temporal aggregate number is not in its shortest form";

  private TemporalAggregatePacking() {}

  /** Bits that hold an unsigned number. */
  static int bits(final long value) {
    return Long.SIZE - Long.numberOfLeadingZeros(value);
  }

  /**
   * Bytes of an unsigned number in its shortest form, which is the only one {@link #unsignedAt}
   * accepts.
   */
  static int unsignedSize(final long value) {
    // Nine sixty-fourths are just above one seventh, close enough for 1 to 64 bits, and need no
    // division.
    return 1 + (9 * bits(value | 1) >>> 6);
  }

  static int octetAt(final byte[] bytes, final int offset) {
    if (offset >= bytes.length) {
      throw new IllegalStateException("Truncated temporal aggregate slot");
    }
    return bytes[offset] & 0xFF;
  }

  static long unsignedAt(final byte[] bytes, final int offset) {
    final int first = octetAt(bytes, offset);
    if (first < 128) {
      return first;
    }
    if (offset < bytes.length - (Long.BYTES - 1)) {
      final long word = HeapBits.decodeAt(bytes, (long) offset << 3, Long.SIZE);
      final long ends = ~word & CONTINUATIONS;
      if (ends != 0) {
        return joined(word & (ends ^ ends - 1), ends);
      }
    }
    return unsignedByBytes(bytes, offset);
  }

  /**
   * The number in up to eight bytes of one word, without a loop: neighbouring groups of 7, 14 and 28
   * bits are moved together. Every point read decodes several such numbers for each part it opens.
   */
  private static long joined(final long word, final long ends) {
    // The word ends with the byte of the lowest end mark. In the shortest form that byte is not zero.
    if ((word & ends - (ends >>> 7)) == 0) {
      throw new IllegalStateException(NOT_SHORTEST);
    }
    long value = word & ~CONTINUATIONS;
    value = value & 0x007F007F007F007FL | (value & 0x7F007F007F007F00L) >>> 1;
    value = value & 0x00003FFF00003FFFL | (value & 0x3FFF00003FFF0000L) >>> 2;
    return value & 0x000000000FFFFFFFL | (value & 0x0FFFFFFF00000000L) >>> 4;
  }

  /** The number byte by byte: nine or ten bytes long, or close to the end of the slot. */
  // Sonar S135: the exits of this hot loop are its compiled shape. Funnelling them through one exit
  // adds a flag test to every step.
  @SuppressWarnings("java:S135")
  private static long unsignedByBytes(final byte[] bytes, final int offset) {
    long value = 0;
    for (int shift = 0, at = offset;; shift += 7, at++) {
      final int next = octetAt(bytes, at);
      if (shift == 63 && next != 1) {
        break;
      }
      value |= (long) (next & 127) << shift;
      if (next < 128) {
        if (next == 0) {
          break;
        }
        return value;
      }
    }
    throw new IllegalStateException(NOT_SHORTEST);
  }

  /** The eight bytes from {@code offset} on, least significant first. */
  static long wordAt(final byte[] bytes, final int offset) {
    return (long) LONG_LE.get(bytes, offset);
  }

  /** Bytes of a part's number: the fewest that hold it, none for 0. */
  static int numberSize(final long value) {
    return bits(value) + 7 >>> 3;
  }

  /**
   * The number of {@code size} bytes that ends before {@code end}, which lies at least eight bytes
   * into the slot: one load that never passes the number, and none for a number without bytes.
   */
  static long numberBefore(final byte[] bytes, final int end, final int size) {
    if (size == 0) {
      return 0;
    }
    final long word = (long) LONG_LE.get(bytes, end - Long.BYTES);
    // The last byte of the number is the highest of the word. In the one form of a number it is not
    // zero.
    if (word >>> Long.SIZE - Byte.SIZE == 0) {
      throw new IllegalStateException(NOT_SHORTEST);
    }
    return word >>> Long.SIZE - (size << 3);
  }

  /** The sum of the sixteen half bytes of a word, each of which is at most 15. */
  static int halfSum(final long word) {
    return (int) (((word & LOW_HALVES) + (word >>> 4 & LOW_HALVES)) * ONES >>> Long.SIZE - Byte.SIZE);
  }

  /** The signed number behind a zigzag-encoded one. */
  static long signed(final long zigzag) {
    return (zigzag >>> 1) ^ -(zigzag & 1);
  }

  static long zigzag(final long value) {
    return (value << 1) ^ (value >> 63);
  }

  static int signedSize(final long value) {
    return unsignedSize(zigzag(value));
  }

  /** The eight bytes of a lent chunk from {@code offset} on, least significant first. */
  static long wordAt(final MemorySegment bytes, final long offset) {
    return bytes.get(WORD, offset);
  }

  static int octetAt(final MemorySegment bytes, final long offset) {
    return bytes.get(ValueLayout.JAVA_BYTE, offset) & 0xFF;
  }

  /** {@link #numberBefore(byte[], int, int)} in a lent chunk. */
  static long numberBefore(final MemorySegment bytes, final long end, final int size) {
    if (size == 0) {
      return 0;
    }
    final long word = bytes.get(WORD, end - Long.BYTES);
    if (word >>> Long.SIZE - Byte.SIZE == 0) {
      throw new IllegalStateException(NOT_SHORTEST);
    }
    return word >>> Long.SIZE - (size << 3);
  }

  /**
   * One packed field of a lent chunk of eight bytes or more, as
   * {@link HeapBits#decodeAt(byte[], long, int)} reads it from an array.
   *
   * @throws IndexOutOfBoundsException if the field does not lie inside the chunk
   */
  static long fieldAt(final MemorySegment bytes, final long bitOffset, final int bitWidth) {
    final long size = bytes.byteSize();
    // Compared as a long: a negative or a huge offset must not wrap into the chunk.
    final long first = bitOffset >>> 3;
    final int shift = (int) (bitOffset & 7L);
    if (first < size - (Long.BYTES - 1)) {
      long value = bytes.get(WORD, first) >>> shift;
      if (bitWidth > Long.SIZE - shift) {
        value |= (bytes.get(ValueLayout.JAVA_BYTE, first + Long.BYTES) & 0xFFL) << (Long.SIZE - shift);
      }
      return value & HeapBits.maskFor(bitWidth);
    }
    if (bitOffset < 0 || bitOffset > (size << 3) - bitWidth) {
      throw new IndexOutOfBoundsException(
          "Packed value at bit " + bitOffset + " of width " + bitWidth + " exceeds " + size + " bytes");
    }
    // A field that starts in the last seven bytes ends in them, or it is empty.
    final long last = size - Long.BYTES;
    final long word = first < size
        ? bytes.get(WORD, last) >>> (first - last << 3)
        : 0L;
    return word >>> shift & HeapBits.maskFor(bitWidth);
  }

  /**
   * How many of {@code count} fields of a lent chunk are at most {@code bound}, as
   * {@link HeapBits#countThrough(byte[], long, int, int, long)} counts them in an array. The width is
   * 0 to 64 and the count is not negative.
   *
   * @throws IndexOutOfBoundsException if the fields do not lie inside the chunk
   */
  static int countThrough(final MemorySegment bytes, final long bitOffset, final int bitWidth, final int count,
      final long bound) {
    final long lastOffset = (bytes.byteSize() << 3) - (long) count * bitWidth;
    if (bitOffset < 0 || bitOffset > lastOffset) {
      throw new IndexOutOfBoundsException(
          "Packed column at bit " + bitOffset + " exceeds " + bytes.byteSize() + " bytes");
    }
    int low = 0;
    int high = count;
    if (bitWidth < 58 && lastOffset - bitOffset > 56) {
      // Every field lies in the eight bytes that start with its first one, and with more than 56 bits
      // behind the last field these lie in the chunk.
      final long mask = HeapBits.maskFor(bitWidth);
      while (low < high) {
        final int middle = (low + high) >>> 1;
        final long offset = bitOffset + (long) middle * bitWidth;
        final long value = bytes.get(WORD, offset >>> 3) >>> (offset & 7L) & mask;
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
      if (Long.compareUnsigned(fieldAt(bytes, bitOffset + (long) middle * bitWidth, bitWidth), bound) <= 0) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  /** A slot of a size known before: whole bytes first, then the packed fields. */
  static final class Output {
    private final byte[] bytes;
    private int at;

    /**
     * A slot that no array can hold fails here, before anything of it is stored.
     *
     * @param header the whole bytes
     * @param bits the packed bits after them
     */
    Output(final int header, final long bits) {
      bytes = new byte[Math.toIntExact(header + (bits + 7 >>> 3))];
    }

    Output octet(final int value) {
      bytes[at++] = (byte) value;
      return this;
    }

    Output unsigned(final long value) {
      long rest = value;
      while ((rest & ~127L) != 0) {
        bytes[at++] = (byte) (rest | 128);
        rest >>>= 7;
      }
      bytes[at++] = (byte) rest;
      return this;
    }

    Output signed(final long value) {
      return unsigned(zigzag(value));
    }

    /** A number of a part in its fewest bytes, least significant first; its length is stored apart. */
    Output number(final long value) {
      for (long rest = value; rest != 0; rest >>>= Byte.SIZE) {
        bytes[at++] = (byte) rest;
      }
      return this;
    }

    /**
     * Ends the whole bytes. The packed fields follow in the returned appender, which must be finished.
     */
    HeapBits.Appender packed() {
      return new HeapBits.Appender(bytes, at);
    }

    byte[] bytes() {
      return bytes;
    }
  }
}
