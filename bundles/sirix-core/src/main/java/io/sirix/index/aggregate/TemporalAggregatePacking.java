package io.sirix.index.aggregate;

import io.sirix.page.pax.BitUnpackSimd;

import java.util.Arrays;

/**
 * The numbers around the packed fields of aggregate slots (FMT-601, FMT-602): shortest LEB128
 * numbers and an append-only output. The packed fields themselves are those of
 * {@link BitUnpackSimd}.
 */
final class TemporalAggregatePacking {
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
    return (bits(value | 1) + 6) / 7;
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
    long value = first & 127;
    for (int shift = 7, at = offset + 1; shift < Long.SIZE; shift += 7, at++) {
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
    throw new IllegalStateException("Temporal aggregate number is not in its shortest form");
  }

  /** The signed number behind a zigzag-encoded one. */
  static long signed(final long zigzag) {
    return (zigzag >>> 1) ^ -(zigzag & 1);
  }

  static long zigzag(final long value) {
    return (value << 1) ^ (value >> 63);
  }

  /** Bytes first, then packed fields without gaps, in an array of the final size. */
  static final class Output {
    private byte[] bytes;
    private long bits;

    Output(final int headerCapacity) {
      bytes = new byte[headerCapacity];
    }

    Output octet(final int value) {
      return packed(value, Byte.SIZE);
    }

    Output unsigned(final long value) {
      long rest = value;
      while ((rest & ~127L) != 0) {
        octet((int) rest & 127 | 128);
        rest >>>= 7;
      }
      return octet((int) rest);
    }

    Output signed(final long value) {
      return unsigned(zigzag(value));
    }

    Output packed(final long value, final int width) {
      BitUnpackSimd.encodeAt(bytes, bits, width, value);
      bits += width;
      return this;
    }

    /**
     * Makes room for exactly this many further bits. A slot that no array can hold fails here, before
     * anything of it is stored.
     */
    Output reserve(final long further) {
      bytes = Arrays.copyOf(bytes, Math.toIntExact((bits + further + 7) >>> 3));
      return this;
    }

    /** The finished slot; the reserved bits must all have been written. */
    byte[] toByteArray() {
      return bytes;
    }
  }
}
