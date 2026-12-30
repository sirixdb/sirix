package io.sirix.index.aggregate;

import io.sirix.page.pax.HeapBits;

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
