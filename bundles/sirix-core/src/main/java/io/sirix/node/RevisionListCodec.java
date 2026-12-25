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
 * revision and blocks for its gaps, in groups of {@value #BLOCK}. A block has one width for the low
 * bits of its gaps; the rest of the few gaps that are wider follows as outliers. It covers one
 * group, or several whose gaps repeat, of which it holds the first ones. Records of kind 35 and the
 * node-history page hold the same bytes.
 */
public final class RevisionListCodec {

  /** Gaps of a full group: the number of an outlier fits {@value #POSITION_BITS} bits. */
  static final int BLOCK = 32;

  private static final int BLOCK_SHIFT = 5;

  /** Groups that a block covers at most when their gaps repeat. */
  private static final int MAX_GROUPS = 64;

  /** More revisions than any byte behind the first revision stands for: 64 groups take 3 bytes. */
  private static final int REVISIONS_PER_BYTE = 683;

  /** Bytes behind a list that {@link #decode} may read and ignores. */
  public static final int SLACK = Long.BYTES;

  private static final int POSITION_BITS = 5;
  private static final int WIDTH_MASK = 0x1F;
  private static final int OUTLIERS = 0x20;
  private static final int REPEATS = 0x40;
  private static final int UNASSIGNED = 0x80;

  // A repetition: its period, whether the first gap stands alone in front of it, and its groups.
  private static final int PERIOD_MASK = 0x3F;
  private static final int LEAD_SHIFT = 6;
  private static final int GROUPS_SHIFT = 8;

  private static final int LONGEST_VARINT = 5;

  private static final ThreadLocal<RevisionListCodec> SCRATCH = ThreadLocal.withInitial(RevisionListCodec::new);

  private final long[] gaps = new long[BLOCK];
  private final long[] outliers = new long[BLOCK];
  /** How many gaps of the block need so many bits. */
  private final int[] gapsOfWidth = new int[Integer.SIZE];
  /** The width of the measured block, and of its widest gap. */
  private int width;
  private int widest;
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
    // A block is never longer than its head and its gaps in 31 bits each: at most 5 bytes per gap.
    final int longest = LONGEST_VARINT * (count + 1);
    if (bytes.length < longest) {
      bytes = new byte[longest];
    }
    int at = putVarint(count, 0);
    at = putVarint(revisions[0], at);
    for (int from = 1; from < count;) {
      final int size = Math.min(BLOCK, count - from);
      final int alone = measureBlock(revisions, from, size);
      final int repetition = repetition(revisions, from, size);
      if (repetition != 0) {
        final int groups = repetition >>> GROUPS_SHIFT;
        final int held = (repetition & PERIOD_MASK) + (repetition >>> LEAD_SHIFT & 1);
        if (measureBlock(revisions, from, held) + 2 < alone + groups - 1) {
          at = writeBlock(held, repetition, at);
          from += groups * BLOCK;
          continue;
        }
        measureBlock(revisions, from, size);
      }
      at = writeBlock(size, 0, at);
      from += BLOCK;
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

  /**
   * The repetition that covers the most groups from a block on, and among these the shortest period.
   * The gaps of the first group are the ones that were measured last.
   *
   * @param from the first revision of the block
   * @param size the gaps of the first group
   * @return the byte that describes its period, and above {@link #GROUPS_SHIFT} its groups; 0 when no
   *         group repeats
   */
  private int repetition(final int[] revisions, final int from, final int size) {
    final int last = size - 1;
    final long lastGap = gaps[last];
    final int limit = Math.min(revisions.length - from, MAX_GROUPS * BLOCK);
    int found = 0;
    int mostGroups = 0;
    // Most lists do not repeat: only a period that the last gap of the group follows is looked at.
    for (int source = last - 1; source >= 0; source--) {
      if (gaps[source] == lastGap) {
        final int period = last - source;
        int unlike = source - 1;
        while (unlike >= 0 && gaps[unlike] == gaps[unlike + period]) {
          unlike--;
        }
        if (unlike < 0 || unlike == 0 && from == 1) {
          final int reach = reach(revisions, from, period, size, limit);
          final int groups = reach + BLOCK - 1 >>> BLOCK_SHIFT;
          if (groups > mostGroups) {
            mostGroups = groups;
            found = groups << GROUPS_SHIFT | unlike + 1 << LEAD_SHIFT | period;
          }
          // Two periods of up to a group that share two groups end together: no other reaches further.
          if (reach == limit || reach >= 2 * BLOCK) {
            return found;
          }
        }
      }
    }
    if (limit > BLOCK) {
      // What holds a whole group repeats in the next one at the earliest.
      if (from == 1 && gaps[0] != lastGap) {
        final int groups = reach(revisions, from, BLOCK - 1, BLOCK, limit) + BLOCK - 1 >>> BLOCK_SHIFT;
        if (groups > Math.max(mostGroups, 1)) {
          mostGroups = groups;
          found = groups << GROUPS_SHIFT | 1 << LEAD_SHIFT | BLOCK - 1;
        }
      }
      final int groups = reach(revisions, from, BLOCK, BLOCK, limit) + BLOCK - 1 >>> BLOCK_SHIFT;
      if (groups > Math.max(mostGroups, 1)) {
        found = groups << GROUPS_SHIFT | BLOCK;
      }
    }
    return found;
  }

  /**
   * How many gaps from a block on repeat with a period that holds for the first {@code known} ones:
   * up to {@code limit}, or whole groups.
   */
  private static int reach(final int[] revisions, final int from, final int period, final int known, final int limit) {
    // Gaps repeat as long as revisions that are a period apart keep their distance.
    int next = from + known;
    final int end = from + limit;
    if (next < end) {
      final int distance = revisions[next - 1] - revisions[next - 1 - period];
      while (next < end && revisions[next] - revisions[next - period] == distance) {
        next++;
      }
    }
    final int reach = next - from;
    return reach == limit
        ? reach
        : reach & -BLOCK;
  }

  /**
   * Find the shortest block for some gaps and keep them, its {@link #width} and the {@link #widest}
   * gap for {@link #writeBlock}.
   *
   * @return its bytes behind the head
   */
  private int measureBlock(final int[] revisions, final int from, final int size) {
    Arrays.fill(gapsOfWidth, 0);
    widest = 0;
    for (int i = 0; i < size; i++) {
      final int gap = revisions[from + i] - revisions[from + i - 1] - 1;
      gaps[i] = gap;
      final int bits = Integer.SIZE - Integer.numberOfLeadingZeros(gap);
      gapsOfWidth[bits]++;
      widest = Math.max(widest, bits);
    }
    width = widest;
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
    return shortest;
  }

  /** Write the {@code size} gaps that were measured last, as one group or as a repetition. */
  private int writeBlock(final int size, final int repetition, final int offset) {
    int at = offset + 1;
    int head = width;
    if (repetition != 0) {
      head |= REPEATS;
      bytes[at++] = (byte) repetition;
      bytes[at++] = (byte) (repetition >>> GROUPS_SHIFT);
    }
    if (width == widest) {
      bytes[offset] = (byte) head;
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
    bytes[offset] = (byte) (OUTLIERS | head);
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
    final long count = varint(source, from);
    final long behindFirst = end - from - (varintBytes(count) + 1);
    return count < 1 || count > 1 + REVISIONS_PER_BYTE * behindFirst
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
    final long first = varint(source, at);
    if (first < 0) {
      return null;
    }
    at += varintBytes(first);
    final int[] revisions = new int[count];
    revisions[0] = (int) first;
    long revision = first;
    for (int block = 1; block < count;) {
      final int rest = count - block;
      int covered = Math.min(BLOCK, rest);
      int held = covered;
      int period = 0;
      // At the end of the list this reads the slack; the block then ends behind the end.
      int head = source.get(ValueLayout.JAVA_BYTE, at++) & 0xFF;
      if (head >= REPEATS) {
        final int repetition = source.get(ValueLayout.JAVA_BYTE, at) & 0xFF;
        final int groups = source.get(ValueLayout.JAVA_BYTE, at + 1) & 0xFF;
        at += 2;
        final int maxLead = block == 1
            ? 1
            : 0;
        period = repetition & PERIOD_MASK;
        held = period + (repetition >>> LEAD_SHIFT);
        covered = Math.min(groups << BLOCK_SHIFT, rest);
        if (head >= UNASSIGNED || repetition >>> LEAD_SHIFT > maxLead || period == 0 || held > BLOCK || held >= covered
            || groups > MAX_GROUPS || groups - 1 << BLOCK_SHIFT >= rest) {
          return null;
        }
        head &= ~REPEATS;
      }
      if (head >= OUTLIERS) {
        at = decodeWithOutliers(source, at, end, head, revisions, block, held);
        if (at == 0) {
          return null;
        }
        for (int i = block; i < block + held; i++) {
          revision += revisions[i] + 1L;
          revisions[i] = (int) revision;
        }
      } else {
        final int width = head;
        final long lane = at;
        at += laneBytes(held, width);
        if (at > end) {
          return null;
        }
        final long mask = (1L << width) - 1;
        for (int i = 0; i < held; i++) {
          revision += BitUnpackSimd.decodeOneLoad(source, lane, width, mask, i) + 1;
          revisions[block + i] = (int) revision;
        }
      }
      if (period != 0) {
        // Behind a revision beyond an int a difference could be negative and lead back.
        if (revision > Integer.MAX_VALUE) {
          return null;
        }
        for (int i = block + held; i < block + covered; i++) {
          revision += revisions[i - period] - revisions[i - period - 1];
          revisions[i] = (int) revision;
        }
      }
      block += covered;
    }
    // No gap is negative, so the last revision is the largest.
    return at == end && revision <= Integer.MAX_VALUE
        ? revisions
        : null;
  }

  /**
   * Put the gaps of a block with outliers into {@code target}.
   *
   * @return where the block ends, or 0 when it breaks a rule
   */
  private static long decodeWithOutliers(final MemorySegment source, final long from, final long end, final int head,
      final int[] target, final int offset, final int size) {
    final int width = head & WIDTH_MASK;
    final int highWidth = source.get(ValueLayout.JAVA_BYTE, from) & 0xFF;
    final int count = source.get(ValueLayout.JAVA_BYTE, from + 1) & 0xFF;
    if (highWidth == 0 || width + highWidth >= Integer.SIZE || count == 0 || count > size) {
      return 0;
    }
    final long lane = from + 2;
    final long outliersAt = lane + laneBytes(size, width);
    final int outlierWidth = POSITION_BITS + highWidth;
    final long blockEnd = outliersAt + laneBytes(count, outlierWidth);
    if (blockEnd > end) {
      return 0;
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
        return 0;
      }
      previous = position;
      target[offset + position] |= (int) (outlier >>> POSITION_BITS) << width;
    }
    return blockEnd;
  }

  /**
   * The varint at {@code from}, or -1 when it exceeds an int or is not minimal. One that passes the
   * end of its list ends in the slack; the callers see that no list ends there.
   */
  private static long varint(final MemorySegment source, final long from) {
    long value = 0;
    for (int i = 0; i < LONGEST_VARINT; i++) {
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
