/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.page.pax.BitUnpackSimd;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * The packed history of FMT-241: a list of strictly ascending revisions as its length, its first
 * revision and blocks of up to {@value #BLOCK} gaps. A block has one width for the low bits of its
 * gaps; the rest of the few gaps that are wider follows as outliers. Records of kind 35 and the
 * node-history page hold the same bytes.
 */
public final class RevisionListCodec {

  /** Gaps of a full block: the number of an outlier fits {@value #POSITION_BITS} bits. */
  static final int BLOCK = 32;

  /** Bytes behind a list that {@link #decode} may read and ignores. */
  public static final int SLACK = Long.BYTES;

  private static final int POSITION_BITS = 5;
  private static final int WIDTH_MASK = 0x1F;
  private static final int OUTLIERS = 0x20;

  /** Head, outlier width and outlier count. */
  private static final int LONGEST_HEAD = 3;
  private static final int LONGEST_VARINT = 5;

  private static final ThreadLocal<RevisionListCodec> SCRATCH = ThreadLocal.withInitial(RevisionListCodec::new);

  private final long[] gaps = new long[BLOCK];
  private final long[] outliers = new long[BLOCK];
  /** How many gaps of the block need so many bits. */
  private final int[] gapsOfWidth = new int[Integer.SIZE];
  private byte[] bytes = new byte[256];

  private RevisionListCodec() {}

  /** The calling thread's codec. What it encoded last is overwritten by its next list. */
  static RevisionListCodec ofThread() {
    return SCRATCH.get();
  }

  /** The bytes of the list that was encoded last, and more behind them. */
  byte[] bytes() {
    return bytes;
  }

  /**
   * Encode a list.
   *
   * @param revisions one or more strictly ascending revisions, none negative
   * @return the number of bytes in {@link #bytes()}
   */
  int encode(final int[] revisions) {
    final int count = revisions.length;
    final int blocks = (count + BLOCK - 2) / BLOCK;
    // No block is longer than one that packs its gaps in 31 bits, without outliers.
    final int longest = 2 * LONGEST_VARINT + blocks * (LONGEST_HEAD + BLOCK * Integer.BYTES);
    if (bytes.length < longest) {
      bytes = new byte[longest];
    }
    int at = putVarint(count, 0);
    at = putVarint(revisions[0], at);
    for (int from = 1; from < count; from += BLOCK) {
      at = encodeBlock(revisions, from, Math.min(BLOCK, count - from), at);
    }
    return at;
  }

  private int putVarint(final int value, final int offset) {
    int at = offset;
    int rest = value;
    while (rest >>> 7 != 0) {
      bytes[at++] = (byte) (rest | 0x80);
      rest >>>= 7;
    }
    bytes[at++] = (byte) rest;
    return at;
  }

  private int encodeBlock(final int[] revisions, final int from, final int size, final int offset) {
    Arrays.fill(gapsOfWidth, 0);
    int widest = 0;
    for (int i = 0; i < size; i++) {
      final int gap = revisions[from + i] - revisions[from + i - 1] - 1;
      gaps[i] = gap;
      final int width = Integer.SIZE - Integer.numberOfLeadingZeros(gap);
      gapsOfWidth[width]++;
      widest = Math.max(widest, width);
    }
    int width = widest;
    int shortest = laneBytes(size, widest);
    int wider = 0;
    for (int candidate = widest - 1; candidate >= 0; candidate--) {
      wider += gapsOfWidth[candidate + 1];
      final int length = laneBytes(size, candidate) + 2 + laneBytes(wider, POSITION_BITS + widest - candidate);
      if (length < shortest) {
        shortest = length;
        width = candidate;
      }
    }

    int at = offset;
    if (width == widest) {
      bytes[at++] = (byte) width;
      BitUnpackSimd.pack(bytes, at, gaps, 0, size, 0, width);
      return at + laneBytes(size, width);
    }
    int count = 0;
    for (int i = 0; i < size; i++) {
      final long high = gaps[i] >>> width;
      if (high != 0) {
        outliers[count++] = high << POSITION_BITS | i;
      }
    }
    bytes[at++] = (byte) (OUTLIERS | width);
    bytes[at++] = (byte) (widest - width);
    bytes[at++] = (byte) count;
    BitUnpackSimd.pack(bytes, at, gaps, 0, size, 0, width);
    at += laneBytes(size, width);
    final int outlierWidth = POSITION_BITS + widest - width;
    BitUnpackSimd.pack(bytes, at, outliers, 0, count, 0, outlierWidth);
    return at + laneBytes(count, outlierWidth);
  }

  private static int laneBytes(final int values, final int width) {
    return values * width + Byte.SIZE - 1 >>> 3;
  }

  /**
   * The number of revisions of a list, without decoding them.
   *
   * @return at least 1, or -1 when it is no varint of minimal length or more than the bytes from
   *         {@code from} to {@code end} can hold
   */
  public static int count(final MemorySegment source, final long from, final long end) {
    final long count = varint(source, from, end);
    // Behind the number and the first revision every byte holds 32 revisions at most.
    final long blocks = end - from - (varintBytes(count) + 1);
    return count < 1 || count > 1 + BLOCK * blocks
        ? -1
        : (int) count;
  }

  /**
   * Decode the list whose bytes lie from {@code from} to {@code end}.
   *
   * @param source has at least {@link #SLACK} bytes behind {@code end}
   * @return its revisions, or {@code null} when the bytes are not a packed history
   */
  public static int @Nullable [] decode(final MemorySegment source, final long from, final long end) {
    final int count = count(source, from, end);
    if (count < 0) {
      return null;
    }
    long at = from + varintBytes(count);
    final long first = varint(source, at, end);
    if (first < 0) {
      return null;
    }
    at += varintBytes(first);
    final int[] revisions = new int[count];
    revisions[0] = (int) first;
    long revision = first;
    for (int block = 1; block < count; block += BLOCK) {
      final int size = Math.min(BLOCK, count - block);
      if (at >= end) {
        return null;
      }
      final int head = source.get(ValueLayout.JAVA_BYTE, at++) & 0xFF;
      final int width = head & WIDTH_MASK;
      if (head >= OUTLIERS) {
        at = decodeWithOutliers(source, at, end, head, revisions, block, size);
        if (at < 0) {
          return null;
        }
        for (int i = block; i < block + size; i++) {
          revision += revisions[i] + 1L;
          revisions[i] = (int) revision;
        }
      } else {
        final long lane = at;
        at += laneBytes(size, width);
        if (at > end) {
          return null;
        }
        final long mask = (1L << width) - 1;
        for (int i = 0; i < size; i++) {
          revision += BitUnpackSimd.decodeOneLoad(source, lane, width, mask, i) + 1;
          revisions[block + i] = (int) revision;
        }
      }
    }
    // No gap is negative, so the last revision is the largest.
    return at == end && revision <= Integer.MAX_VALUE
        ? revisions
        : null;
  }

  /**
   * Put the gaps of a block with outliers into {@code target}.
   *
   * @return where the block ends, or -1 when it breaks a rule
   */
  private static long decodeWithOutliers(final MemorySegment source, final long from, final long end, final int head,
      final int[] target, final int offset, final int size) {
    if (head >= OUTLIERS << 1 || from + 2 > end) {
      return -1;
    }
    final int width = head & WIDTH_MASK;
    final int highWidth = source.get(ValueLayout.JAVA_BYTE, from) & 0xFF;
    final int count = source.get(ValueLayout.JAVA_BYTE, from + 1) & 0xFF;
    if (highWidth == 0 || width + highWidth >= Integer.SIZE || count == 0 || count > size) {
      return -1;
    }
    final long lane = from + 2;
    final long outliersAt = lane + laneBytes(size, width);
    final int outlierWidth = POSITION_BITS + highWidth;
    final long blockEnd = outliersAt + laneBytes(count, outlierWidth);
    if (blockEnd > end) {
      return -1;
    }
    final long mask = (1L << width) - 1;
    for (int i = 0; i < size; i++) {
      target[offset + i] = (int) BitUnpackSimd.decodeOneLoad(source, lane, width, mask, i);
    }
    final long outlierMask = (1L << outlierWidth) - 1;
    int previous = -1;
    for (int i = 0; i < count; i++) {
      final long outlier = BitUnpackSimd.decodeOneLoad(source, outliersAt, outlierWidth, outlierMask, i);
      final int position = (int) outlier & BLOCK - 1;
      if (position <= previous || position >= size) {
        return -1;
      }
      previous = position;
      target[offset + position] |= (int) (outlier >>> POSITION_BITS) << width;
    }
    return blockEnd;
  }

  /**
   * The varint at {@code from}, or -1 when it exceeds an int, passes {@code end} or is not minimal.
   */
  private static long varint(final MemorySegment source, final long from, final long end) {
    long value = 0;
    for (int i = 0; i < LONGEST_VARINT && from + i < end; i++) {
      final byte next = source.get(ValueLayout.JAVA_BYTE, from + i);
      value |= (long) (next & 0x7F) << 7 * i;
      if (next >= 0) {
        return next == 0 && i > 0 || value > Integer.MAX_VALUE
            ? -1
            : value;
      }
    }
    return -1;
  }

  private static int varintBytes(final long value) {
    return Math.max(1, (Long.SIZE - Long.numberOfLeadingZeros(value) + 6) / 7);
  }
}
