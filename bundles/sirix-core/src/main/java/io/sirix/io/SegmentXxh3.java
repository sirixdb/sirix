/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.node.LE;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * The unseeded XXH3-64 of a memory segment longer than {@link #SHORT_INPUT} bytes, the length from
 * which XXH3 works on stripes of 64 bytes.
 *
 * <p>
 * The value is that of the library ({@code HashAccessesEquivalenceTest} and
 * {@code SegmentXxh3PropertyTest} hold both together). The library reads its input through a
 * virtual call for each eight bytes, and its one loop serves arrays and segments, so those calls
 * are not inlined. That was tolerable while a page was hashed once; since every reference carries a
 * checksum (FMT-249), a small commit hashes each older fragment of a leaf that it reads. This loop
 * reads the segment directly and keeps the eight sums in locals. It is scalar on purpose: a loop
 * over vectors would need the vector interface started, and compiled, before the first page of a
 * process.
 *
 * <p>
 * The loop exists twice, over a segment and over a byte buffer, and the two differ in nothing but
 * the read of a word. Compiled by the top tier the loop over a buffer is no slower than the other.
 * Before that the two differ widely: a read of a segment goes through a var handle, which the first
 * tier does not inline, so each word is a chain of about ten calls there, while a read of a byte
 * buffer is a few small methods. The first commits of a process run in that state, and the reader
 * of a file holds each page in a byte buffer anyway, so its checksum reads the buffer itself. One
 * loop for both would need a view of the other kind for every page, an object that stays allocated
 * as soon as memory of two kinds reaches the one call.
 */
final class SegmentXxh3 {

  /** Inputs of up to this many bytes take the short forms of XXH3, which the library keeps. */
  static final int SHORT_INPUT = 240;

  /**
   * A little-endian word of a segment. The handle is a constant of this class, and the class is
   * initialized when a native image is built (see the module's {@code native-image.properties}): an
   * image folds no other handle, and a read through a handle that it did not fold takes about 140
   * nanoseconds instead of a few. {@code MemorySegment.get} with a layout fetches the handle from the
   * layout at run time and is such a read. {@code SegmentXxh3ConstantsTest} holds the three together.
   */
  private static final VarHandle WORD = LE.LONG.varHandle();

  private static final int STRIPE_SHIFT = 6;
  private static final int STRIPE_BYTES = 1 << STRIPE_SHIFT;
  /**
   * Stripes until every word of the secret was used; the sums are scrambled after each such block.
   */
  private static final int STRIPES_PER_BLOCK = 16;

  private static final long PRIME32_1 = 0x9E3779B1L;
  private static final long PRIME32_2 = 0x85EBCA77L;
  private static final long PRIME32_3 = 0xC2B2AE3DL;
  private static final long PRIME64_1 = 0x9E3779B185EBCA87L;
  private static final long PRIME64_2 = 0xC2B2AE3D27D4EB4FL;
  private static final long PRIME64_3 = 0x165667B19E3779F9L;
  private static final long PRIME64_4 = 0x85EBCA77C2B2AE63L;
  private static final long PRIME64_5 = 0x27D4EB2F165667C5L;
  private static final long PRIME_AVALANCHE = 0x165667919E3779F9L;

  private static final long LOW_HALF = 0xFFFFFFFFL;

  /**
   * The 192 bytes of the default secret as words from byte 0; a stripe starts one word after the
   * last.
   */
  private static final long[] SECRET =
      {0xBE4BA423396CFEB8L, 0x1CAD21F72C81017CL, 0xDB979083E96DD4DEL, 0x1F67B3B7A4A44072L, 0x78E5C0CC4EE679CBL,
          0x2172FFCC7DD05A82L, 0x8E2443F7744608B8L, 0x4C263A81E69035E0L, 0xCB00C391BB52283CL, 0xA32E531B8B65D088L,
          0x4EF90DA297486471L, 0xD8ACDEA946EF1938L, 0x3F349CE33F76FAA8L, 0x1D4F0BC7C7BBDCF9L, 0x3159B4CD4BE0518AL,
          0x647378D9C97E9FC8L, 0xC3EBD33483ACC5EAL, 0xEB6313FAFFA081C5L, 0x49DAF0B751DD0D17L, 0x9E68D429265516D3L,
          0xFCA1477D58BE162BL, 0xCE31D07AD1B8F88FL, 0x280416958F3ACB45L, 0x7E404BBBCAFBD7AFL};
  /** First word of {@link #SECRET} that scrambles the sums. */
  private static final int SCRAMBLE = 16;

  /** The secret from byte 121, for the last stripe of an input. */
  private static final long[] SECRET_OF_LAST_STRIPE = {0xEA647378D9C97E9FL, 0xC5C3EBD33483ACC5L, 0x17EB6313FAFFA081L,
      0xD349DAF0B751DD0DL, 0x2B9E68D429265516L, 0x8FFCA1477D58BE16L, 0x45CE31D07AD1B8F8L, 0xAF280416958F3ACBL};

  /** The secret from byte 11, for joining the eight sums. */
  private static final long[] SECRET_OF_JOIN = {0x6DD4DE1CAD21F72CL, 0xA44072DB979083E9L, 0xE679CB1F67B3B7A4L,
      0xD05A8278E5C0CC4EL, 0x4608B82172FFCC7DL, 0x9035E08E2443F774L, 0x52283C4C263A81E6L, 0x65D088CB00C391BBL};

  private SegmentXxh3() {
    throw new AssertionError("no instances");
  }

  /**
   * @param input the bytes to hash, all of them, more than {@link #SHORT_INPUT}
   * @return their XXH3-64 with seed 0
   * @throws IllegalArgumentException if the input is shorter
   */
  static long hash(final MemorySegment input) {
    final long length = input.byteSize();
    if (length <= SHORT_INPUT) {
      throw new IllegalArgumentException(
          "The striped form of XXH3 needs more than " + SHORT_INPUT + " bytes: " + length);
    }
    long a0 = PRIME32_3;
    long a1 = PRIME64_1;
    long a2 = PRIME64_2;
    long a3 = PRIME64_3;
    long a4 = PRIME64_4;
    long a5 = PRIME32_2;
    long a6 = PRIME64_5;
    long a7 = PRIME32_1;
    final long[] secret = SECRET;
    // The last stripe ends with the input and is read once more, or for the first time, below.
    final long stripes = (length - 1) >>> STRIPE_SHIFT;
    for (long done = 0; done < stripes; done += STRIPES_PER_BLOCK) {
      final int inBlock = (int) Math.min(STRIPES_PER_BLOCK, stripes - done);
      final long block = done << STRIPE_SHIFT;
      for (int stripe = 0; stripe < inBlock; stripe++) {
        final long at = block + ((long) stripe << STRIPE_SHIFT);
        final long d0 = (long) WORD.get(input, at);
        final long d1 = (long) WORD.get(input, at + 8);
        final long d2 = (long) WORD.get(input, at + 16);
        final long d3 = (long) WORD.get(input, at + 24);
        final long d4 = (long) WORD.get(input, at + 32);
        final long d5 = (long) WORD.get(input, at + 40);
        final long d6 = (long) WORD.get(input, at + 48);
        final long d7 = (long) WORD.get(input, at + 56);
        a0 += d1 + product(d0 ^ secret[stripe]);
        a1 += d0 + product(d1 ^ secret[stripe + 1]);
        a2 += d3 + product(d2 ^ secret[stripe + 2]);
        a3 += d2 + product(d3 ^ secret[stripe + 3]);
        a4 += d5 + product(d4 ^ secret[stripe + 4]);
        a5 += d4 + product(d5 ^ secret[stripe + 5]);
        a6 += d7 + product(d6 ^ secret[stripe + 6]);
        a7 += d6 + product(d7 ^ secret[stripe + 7]);
      }
      if (inBlock == STRIPES_PER_BLOCK) {
        a0 = scramble(a0, secret[SCRAMBLE]);
        a1 = scramble(a1, secret[SCRAMBLE + 1]);
        a2 = scramble(a2, secret[SCRAMBLE + 2]);
        a3 = scramble(a3, secret[SCRAMBLE + 3]);
        a4 = scramble(a4, secret[SCRAMBLE + 4]);
        a5 = scramble(a5, secret[SCRAMBLE + 5]);
        a6 = scramble(a6, secret[SCRAMBLE + 6]);
        a7 = scramble(a7, secret[SCRAMBLE + 7]);
      }
    }
    final long at = length - STRIPE_BYTES;
    final long[] last = SECRET_OF_LAST_STRIPE;
    final long d0 = (long) WORD.get(input, at);
    final long d1 = (long) WORD.get(input, at + 8);
    final long d2 = (long) WORD.get(input, at + 16);
    final long d3 = (long) WORD.get(input, at + 24);
    final long d4 = (long) WORD.get(input, at + 32);
    final long d5 = (long) WORD.get(input, at + 40);
    final long d6 = (long) WORD.get(input, at + 48);
    final long d7 = (long) WORD.get(input, at + 56);
    a0 += d1 + product(d0 ^ last[0]);
    a1 += d0 + product(d1 ^ last[1]);
    a2 += d3 + product(d2 ^ last[2]);
    a3 += d2 + product(d3 ^ last[3]);
    a4 += d5 + product(d4 ^ last[4]);
    a5 += d4 + product(d5 ^ last[5]);
    a6 += d7 + product(d6 ^ last[6]);
    a7 += d6 + product(d7 ^ last[7]);
    final long[] join = SECRET_OF_JOIN;
    final long joined = length * PRIME64_1 + folded(a0 ^ join[0], a1 ^ join[1]) + folded(a2 ^ join[2], a3 ^ join[3])
        + folded(a4 ^ join[4], a5 ^ join[5]) + folded(a6 ^ join[6], a7 ^ join[7]);
    final long mixed = (joined ^ joined >>> 37) * PRIME_AVALANCHE;
    return mixed ^ mixed >>> 32;
  }

  /**
   * The value of {@link #hash(MemorySegment)} for a range of a byte buffer, read from the buffer
   * itself. Position and limit of the buffer are not moved; the limit bounds the range.
   *
   * @param input a buffer whose order is little-endian
   * @param from index of the first byte to hash
   * @param length number of bytes to hash, more than {@link #SHORT_INPUT}
   * @return their XXH3-64 with seed 0
   * @throws IllegalArgumentException if the input is shorter, or the buffer's order is big-endian
   * @throws IndexOutOfBoundsException if the range does not lie below the buffer's limit; the buffer
   *         checks each read, and the last stripe ends with the range
   */
  static long hash(final ByteBuffer input, final int from, final int length) {
    if (length <= SHORT_INPUT) {
      throw new IllegalArgumentException(
          "The striped form of XXH3 needs more than " + SHORT_INPUT + " bytes: " + length);
    }
    if (input.order() != ByteOrder.LITTLE_ENDIAN) {
      throw new IllegalArgumentException("The words of XXH3 are little-endian, the buffer is not");
    }
    long a0 = PRIME32_3;
    long a1 = PRIME64_1;
    long a2 = PRIME64_2;
    long a3 = PRIME64_3;
    long a4 = PRIME64_4;
    long a5 = PRIME32_2;
    long a6 = PRIME64_5;
    long a7 = PRIME32_1;
    final long[] secret = SECRET;
    // The last stripe ends with the input and is read once more, or for the first time, below.
    final int stripes = (length - 1) >>> STRIPE_SHIFT;
    for (int done = 0; done < stripes; done += STRIPES_PER_BLOCK) {
      final int inBlock = Math.min(STRIPES_PER_BLOCK, stripes - done);
      final int block = from + (done << STRIPE_SHIFT);
      for (int stripe = 0; stripe < inBlock; stripe++) {
        final int at = block + (stripe << STRIPE_SHIFT);
        final long d0 = input.getLong(at);
        final long d1 = input.getLong(at + 8);
        final long d2 = input.getLong(at + 16);
        final long d3 = input.getLong(at + 24);
        final long d4 = input.getLong(at + 32);
        final long d5 = input.getLong(at + 40);
        final long d6 = input.getLong(at + 48);
        final long d7 = input.getLong(at + 56);
        a0 += d1 + product(d0 ^ secret[stripe]);
        a1 += d0 + product(d1 ^ secret[stripe + 1]);
        a2 += d3 + product(d2 ^ secret[stripe + 2]);
        a3 += d2 + product(d3 ^ secret[stripe + 3]);
        a4 += d5 + product(d4 ^ secret[stripe + 4]);
        a5 += d4 + product(d5 ^ secret[stripe + 5]);
        a6 += d7 + product(d6 ^ secret[stripe + 6]);
        a7 += d6 + product(d7 ^ secret[stripe + 7]);
      }
      if (inBlock == STRIPES_PER_BLOCK) {
        a0 = scramble(a0, secret[SCRAMBLE]);
        a1 = scramble(a1, secret[SCRAMBLE + 1]);
        a2 = scramble(a2, secret[SCRAMBLE + 2]);
        a3 = scramble(a3, secret[SCRAMBLE + 3]);
        a4 = scramble(a4, secret[SCRAMBLE + 4]);
        a5 = scramble(a5, secret[SCRAMBLE + 5]);
        a6 = scramble(a6, secret[SCRAMBLE + 6]);
        a7 = scramble(a7, secret[SCRAMBLE + 7]);
      }
    }
    final int at = from + length - STRIPE_BYTES;
    final long[] last = SECRET_OF_LAST_STRIPE;
    final long d0 = input.getLong(at);
    final long d1 = input.getLong(at + 8);
    final long d2 = input.getLong(at + 16);
    final long d3 = input.getLong(at + 24);
    final long d4 = input.getLong(at + 32);
    final long d5 = input.getLong(at + 40);
    final long d6 = input.getLong(at + 48);
    final long d7 = input.getLong(at + 56);
    a0 += d1 + product(d0 ^ last[0]);
    a1 += d0 + product(d1 ^ last[1]);
    a2 += d3 + product(d2 ^ last[2]);
    a3 += d2 + product(d3 ^ last[3]);
    a4 += d5 + product(d4 ^ last[4]);
    a5 += d4 + product(d5 ^ last[5]);
    a6 += d7 + product(d6 ^ last[6]);
    a7 += d6 + product(d7 ^ last[7]);
    final long[] join = SECRET_OF_JOIN;
    final long joined = (long) length * PRIME64_1 + folded(a0 ^ join[0], a1 ^ join[1])
        + folded(a2 ^ join[2], a3 ^ join[3]) + folded(a4 ^ join[4], a5 ^ join[5]) + folded(a6 ^ join[6], a7 ^ join[7]);
    final long mixed = (joined ^ joined >>> 37) * PRIME_AVALANCHE;
    return mixed ^ mixed >>> 32;
  }

  /** The low half of a word times its high half. */
  private static long product(final long keyed) {
    return (keyed & LOW_HALF) * (keyed >>> Integer.SIZE);
  }

  private static long scramble(final long sum, final long key) {
    return (sum ^ sum >>> 47 ^ key) * PRIME32_1;
  }

  /** Both halves of the product of 128 bits, one over the other. */
  private static long folded(final long left, final long right) {
    return left * right ^ Math.unsignedMultiplyHigh(left, right);
  }
}
