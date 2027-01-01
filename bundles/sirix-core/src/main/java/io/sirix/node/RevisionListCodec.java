/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.HeapBits;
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

  /** How many gaps at the end of a group decide which periods are looked at one by one. */
  private static final int CHECKED_GAPS = 4;

  /**
   * The shortest list that vectors decode. Shorter ones do not gain, and a process whose lists are
   * all short then does not pay for compiling them.
   */
  private static final int LEAST_FOR_VECTORS = 64;

  /** The widest gaps of which a word holds four behind up to seven other bits. */
  private static final int WIDEST_OF_FOUR = 14;

  /** From how many revisions before a repetition is copied at least. */
  private static final int REPEAT_DISTANCE = 16;

  /** Gaps that a repetition covers at least and does not hold: fewer save next to nothing. */
  private static final int LEAST_REPEATED = 8;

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

  private static final long LOW_BIT_OF_PAIRS = 0x5555_5555_5555_5555L;

  /** Revisions of a common list that a search passes with one look. */
  private static final int SEARCH_STEP = 8;

  /** Lists of more revisions leave no scratch memory behind. */
  private static final int MOST_KEPT = 8192;

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RevisionListCodec> SCRATCH = ThreadLocal.withInitial(RevisionListCodec::new);

  private final long[] gaps = new long[BLOCK];
  private final long[] outliers = new long[BLOCK];
  /** How many gaps of the block need so many bits. */
  private final int[] gapsOfWidth = new int[Integer.SIZE];
  /**
   * Two bits of each measured gap, the last gap in the highest bits: the gap itself when it is below
   * 4.
   */
  private long sketch;
  /** The width of the measured block, and of its widest gap. */
  private int width;
  private int widest;
  private byte[] bytes = new byte[256];
  /** The two parts of the joined list that was read last. */
  private int[] own = new int[BLOCK];
  private int[] common = new int[256];
  /** Where in the common list each own revision belongs. */
  private int[] places = new int[BLOCK];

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
    return encode(revisions, revisions.length);
  }

  /** {@link #encode(int[])} for the first {@code count} revisions of an array. */
  // Sonar S127: the loop moves its own position by what it consumed. A second variable would add a
  // store to every step.
  @SuppressWarnings("java:S127")
  private int encode(final int[] revisions, final int count) {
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
      final int repetition = repetition(revisions, count, from, size);
      final int groups = repetition >>> GROUPS_SHIFT;
      // Its period and groups take two bytes, its gaps one at least, unless all of them are 0.
      if (repetition != 0 && (alone + groups > 4 || alone == 0)) {
        final int held = (repetition & PERIOD_MASK) + (repetition >>> LEAD_SHIFT & 1);
        final long sketchAlone = sketch;
        final int widthAlone = width;
        final int widestAlone = widest;
        if (measureBlock(revisions, from, held) + 2 < alone + groups - 1) {
          at = writeBlock(held, repetition, at);
          from += groups * BLOCK;
          continue;
        }
        // The gaps are still there: the ones held are the first ones of the group.
        sketch = sketchAlone;
        width = widthAlone;
        widest = widestAlone;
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
   * It covers at least {@link #LEAST_REPEATED} gaps more than it holds. The gaps of the first group
   * are the ones that were measured last.
   *
   * @param count the revisions of the list
   * @param from the first revision of the block
   * @param size the gaps of the first group
   * @return the byte that describes its period, and above {@link #GROUPS_SHIFT} its groups; 0 when no
   *         group repeats
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private int repetition(final int[] revisions, final int count, final int from, final int size) {
    final int limit = Math.min(count - from, MAX_GROUPS * BLOCK);
    final int longest = longestPeriod(limit);
    if (longest <= 0) {
      return 0;
    }
    int found = 0;
    int mostGroups = 0;
    long candidates = periodCandidates();
    while (true) {
      final int zeros = Long.numberOfLeadingZeros(candidates);
      final int period = zeros >>> 1;
      if (period > longest) {
        return found;
      }
      // The same two bits of all gaps; what a period has in front of the second gap says nothing.
      if ((sketch ^ sketch << 2 * period) >>> 2 * period >>> Long.SIZE - 2 * size + 2 == 0) {
        int lead = size - period;
        while (lead > 0 && gaps[lead - 1] == gaps[lead - 1 + period]) {
          lead--;
        }
        if (lead == 0 || lead == 1 && from == 1) {
          final int reach = reach(revisions, from, period, size, limit);
          final int groups = reach + BLOCK - 1 >>> BLOCK_SHIFT;
          if (groups > mostGroups && reach >= lead + period + LEAST_REPEATED) {
            mostGroups = groups;
            found = groups << GROUPS_SHIFT | lead << LEAD_SHIFT | period;
          }
          // Two periods of up to a group that share two groups end together: no other reaches further.
          if (reach == limit || reach >= 2 * BLOCK) {
            return found;
          }
        }
      }
      if (period == BLOCK) {
        return found;
      }
      candidates &= ~(Long.MIN_VALUE >>> zeros);
    }
  }

  /**
   * The longest period that is looked at when {@code limit} gaps are left: a repetition holds one
   * period and covers {@link #LEAST_REPEATED} gaps more. Not positive when none is.
   */
  static int longestPeriod(final int limit) {
    return Math.min(BLOCK, limit - LEAST_REPEATED);
  }

  /**
   * The periods with which the last {@link #CHECKED_GAPS} gaps of the group that
   * {@link #measureBlock} took last can repeat, judged by two bits of each: all periods at once,
   * because most lists have none.
   *
   * @return a word with bit 62 - 2 p for each period p from 1 to 31 that may hold
   */
  long periodCandidates() {
    final long bits = sketch;
    long candidates = LOW_BIT_OF_PAIRS >>> 2;
    for (int behind = 0; behind < 2 * CHECKED_GAPS; behind += 2) {
      final long unlike = bits ^ (bits << behind >>> Long.SIZE - 2) * LOW_BIT_OF_PAIRS;
      // The first gap of a full group may stand alone, so it contradicts no period. A shorter group is
      // the last one, and the periods it can have reach only gaps that it holds.
      final long like = ~(unlike | unlike >>> 1) | 1;
      candidates &= like << behind | (1L << behind) - 1;
    }
    return candidates;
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
  int measureBlock(final int[] revisions, final int from, final int size) {
    Arrays.fill(gapsOfWidth, 0);
    int widestGap = 0;
    long pairs = 0;
    for (int i = 0; i < size; i++) {
      final int gap = revisions[from + i] - revisions[from + i - 1] - 1;
      gaps[i] = gap;
      final int bits = Integer.SIZE - Integer.numberOfLeadingZeros(gap);
      // A regular node that misses one change has a gap of 2 g + 1 among gaps of g: mostly another pair.
      pairs = pairs >>> 2 | (long) (gap ^ gap >>> 2) << Long.SIZE - 2;
      gapsOfWidth[bits]++;
      widestGap = Math.max(widestGap, bits);
    }
    int bestWidth = widestGap;
    int shortest = laneBytes(size, widestGap);
    int wider = 0;
    for (int candidate = widestGap - 1; candidate >= 0; candidate--) {
      wider += gapsOfWidth[candidate + 1];
      final int length = laneBytes(size, candidate) + 2 + laneBytes(wider, POSITION_BITS + widestGap - candidate);
      if (length < shortest) {
        shortest = length;
        bestWidth = candidate;
      }
    }
    sketch = pairs;
    width = bestWidth;
    widest = widestGap;
    return shortest;
  }

  /** Write the {@code size} gaps that were measured last, as one group or as a repetition. */
  private int writeBlock(final int size, final int repetition, final int offset) {
    final int highWidth = widest - width;
    int at = offset + 1;
    int head = width;
    if (repetition != 0) {
      head |= REPEATS;
      bytes[at++] = (byte) repetition;
      bytes[at++] = (byte) (repetition >>> GROUPS_SHIFT);
    }
    int count = 0;
    if (highWidth != 0) {
      head |= OUTLIERS;
      count = collectOutliers(size);
      bytes[at++] = (byte) highWidth;
      bytes[at++] = (byte) count;
    }
    bytes[offset] = (byte) head;
    if (widest <= 2) {
      writeSketch(size, at);
    } else {
      HeapBits.pack(bytes, at, gaps, 0, size, 0, width);
    }
    at += laneBytes(size, width);
    if (highWidth != 0) {
      HeapBits.pack(bytes, at, outliers, 0, count, 0, POSITION_BITS + highWidth);
      at += laneBytes(count, POSITION_BITS + highWidth);
    }
    return at;
  }

  /** The lane of gaps of up to two bits: measuring the block has put them side by side. */
  private void writeSketch(final int size, final int offset) {
    long lane = sketch >>> Long.SIZE - 2 * size;
    if (width == 1) {
      lane = Long.compress(lane, LOW_BIT_OF_PAIRS);
    }
    for (int at = offset, end = offset + laneBytes(size, width); at < end; at++) {
      bytes[at] = (byte) lane;
      lane >>>= Byte.SIZE;
    }
  }

  private int collectOutliers(final int size) {
    int count = 0;
    for (int i = 0; i < size; i++) {
      final long high = gaps[i] >>> width;
      if (high != 0) {
        outliers[count++] = high << POSITION_BITS | i;
      }
    }
    return count;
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
    final int[] revisions = new int[count];
    return decode(source, from, end, count, revisions)
        ? revisions
        : null;
  }

  /**
   * Decode a list whose {@link #count} is known.
   *
   * @param revisions room for {@code count} revisions, all of them 0
   * @return whether the bytes are a packed history
   */
  // Sonar S127: the loop moves its own position by what it consumed. A second variable would add a
  // store to every step.
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings({"java:S127", "java:S3776"})
  private static boolean decode(final MemorySegment source, final long from, final long end, final int count,
      final int[] revisions) {
    long at = from + varintBytes(count);
    final long first = varint(source, at);
    if (first < 0) {
      return false;
    }
    at += varintBytes(first);
    revisions[0] = (int) first;
    final boolean vectors =
        count >= LEAST_FOR_VECTORS && BitUnpackSimd.vectorProfitable(count) && RevisionGapVectors.NATIVE;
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
          return false;
        }
        head &= ~REPEATS;
      }
      final int width = head & WIDTH_MASK;
      final long lane = head < OUTLIERS
          ? at
          : at + 2;
      final long laneEnd = lane + laneBytes(held, width);
      if (laneEnd > end) {
        return false;
      }
      if (head < OUTLIERS) {
        at = laneEnd;
      } else {
        final int highWidth = source.get(ValueLayout.JAVA_BYTE, at) & 0xFF;
        final int outliers = source.get(ValueLayout.JAVA_BYTE, at + 1) & 0xFF;
        if (highWidth == 0 || width + highWidth >= Integer.SIZE || outliers == 0 || outliers > held) {
          return false;
        }
        at = laneEnd + laneBytes(outliers, POSITION_BITS + highWidth);
        if (at > end) {
          return false;
        }
        final long high =
            putHighBits(source, laneEnd, POSITION_BITS + highWidth, outliers, width, revisions, block, held);
        if (high < 0 || revision + high > Integer.MAX_VALUE) {
          return false;
        }
      }
      if (vectors && held == BLOCK && width <= RevisionGapVectors.WIDEST) {
        if (width <= RevisionGapVectors.WIDEST_OF_EIGHT) {
          RevisionGapVectors.addGaps(source, lane, width, revisions, block, BLOCK, (int) revision);
        } else {
          RevisionGapVectors.addWideGaps(source, lane, width, revisions, block, BLOCK, (int) revision);
        }
        // The gaps add less than 2^32, so the lower half of the sum says all of it.
        revision += revisions[block + BLOCK - 1] - (int) revision & 0xFFFF_FFFFL;
      } else if (head <= Byte.SIZE) {
        revision = addNarrowGaps(source, lane, width, revisions, block, held, revision);
      } else {
        revision = addGaps(source, lane, width, revisions, block, held, revision);
      }
      if (period != 0) {
        // Behind a revision beyond an int a difference could be negative and lead back.
        if (revision > Integer.MAX_VALUE) {
          return false;
        }
        // Gaps that repeat add the same in every period.
        final int last = block + held - 1;
        final int before = last - period;
        final int step = revisions[last] - revisions[before];
        final int repeated = covered - held;
        final long whole = (long) (repeated / period) * step;
        revision += whole + revisions[before + repeated % period] - revisions[before];
        if (revision > Integer.MAX_VALUE) {
          return false;
        }
        repeat(revisions, block + held, block + covered, period, step);
      }
      block += covered;
    }
    // No gap is negative, so the last revision is the largest.
    return at == end && revision <= Integer.MAX_VALUE;
  }

  // -------------------------------------------------------------------------------------------
  // Joined lists (FMT-244)
  // -------------------------------------------------------------------------------------------

  /**
   * Decode a joined list: its own part and, behind its first revision, what only one of the own part
   * and the common list has.
   *
   * @param source has at least {@link #SLACK} bytes behind both ends
   * @return the revisions, or {@code null} when one of the two is no packed history
   */
  public static int @Nullable [] decodeJoined(final MemorySegment source, final long ownFrom, final long ownEnd,
      final long commonFrom, final long commonEnd) {
    final int commonCount = count(source, commonFrom, commonEnd);
    if (commonCount < 0) {
      return null;
    }
    // Read once and dropped, so it lies in memory of the thread.
    final RevisionListCodec scratch = SCRATCH.get();
    final int[] common = scratch.commonList(commonCount);
    return decodeInto(source, commonFrom, commonEnd, commonCount, common)
        ? scratch.joinOwn(source, ownFrom, ownEnd, common, commonCount)
        : null;
  }

  /**
   * {@link #decodeJoined} with a common list that is decoded already.
   *
   * @param source has at least {@link #SLACK} bytes behind {@code ownEnd}
   * @param common the revisions of the common list, which stay as they are
   * @return the revisions, or {@code null} when the own part is no packed history
   */
  public static int @Nullable [] join(final MemorySegment source, final long ownFrom, final long ownEnd,
      final int[] common) {
    return SCRATCH.get().joinOwn(source, ownFrom, ownEnd, common, common.length);
  }

  private int @Nullable [] joinOwn(final MemorySegment source, final long ownFrom, final long ownEnd,
      final int[] common, final int commonCount) {
    final int ownCount = count(source, ownFrom, ownEnd);
    if (ownCount < 0) {
      return null;
    }
    final int[] ownList = ownPart(ownCount);
    return decodeInto(source, ownFrom, ownEnd, ownCount, ownList)
        ? join(ownList, ownCount, common, commonCount)
        : null;
  }

  private int[] ownPart(final int count) {
    if (count > MOST_KEPT) {
      return new int[count];
    }
    if (own.length < count) {
      own = new int[Math.max(count, 2 * own.length)];
    }
    return own;
  }

  private int[] commonList(final int count) {
    if (count > MOST_KEPT) {
      return new int[count];
    }
    if (common.length < count) {
      common = new int[Math.max(count, 2 * common.length)];
    }
    return common;
  }

  private int[] join(final int[] own, final int ownCount, final int[] common, final int commonCount) {
    if (places.length < ownCount) {
      places = new int[Math.max(ownCount, 2 * places.length)];
    }
    // First where each own revision belongs, so that the list is allocated once in its size.
    final int[] localPlaces = this.places;
    final int start = behind(common, 0, commonCount, own[0]);
    int next = start;
    int omitted = 0;
    for (int i = 1; i < ownCount; i++) {
      final int revision = own[i];
      // Often the common changes that the node missed one after the other before it joined.
      if (next < commonCount && common[next] < revision) {
        next = behind(common, next, commonCount, revision - 1);
      }
      localPlaces[i] = next;
      if (next < commonCount && common[next] == revision) {
        next++;
        omitted++;
      }
    }
    final int[] joined = new int[ownCount + commonCount - start - 2 * omitted];
    joined[0] = own[0];
    int count = 1;
    next = start;
    for (int i = 1; i < ownCount; i++) {
      // The own revisions are few, so the common ones between two of them are copied at once.
      final int place = localPlaces[i];
      if (place != next) {
        System.arraycopy(common, next, joined, count, place - next);
        count += place - next;
        next = place;
      }
      if (next < commonCount && common[next] == own[i]) {
        next++;
      } else {
        joined[count++] = own[i];
      }
    }
    System.arraycopy(common, next, joined, count, commonCount - next);
    return joined;
  }

  /**
   * The place of the first revision from {@code from} on that is larger than {@code revision}. It is
   * searched in steps and then without a branch: a binary search guesses wrong at every second look.
   */
  private static int behind(final int[] revisions, final int from, final int to, final int revision) {
    int place = from;
    while (place + SEARCH_STEP <= to && revisions[place + SEARCH_STEP - 1] <= revision) {
      place += SEARCH_STEP;
    }
    final int stop = Math.min(place + SEARCH_STEP, to);
    int smaller = 0;
    for (int i = place; i < stop; i++) {
      // Neither is negative: 1 when the revision here is not larger.
      smaller += revisions[i] - revision - 1 >>> Integer.SIZE - 1;
    }
    return place + smaller;
  }

  /**
   * The own part with which a list joins a common one.
   *
   * @param revisions the list in its first {@code count} places
   * @param common the common list in its first {@code commonCount} places
   * @param own takes the own part and has room for {@code most} revisions
   * @return the number of its revisions, or -1 when it has more than {@code most}
   */
  public static int split(final int[] revisions, final int count, final int[] common, final int commonCount,
      final int[] own, final int most) {
    own[0] = revisions[0];
    int size = 1;
    int next = behind(common, 0, commonCount, revisions[0]);
    int i = 1;
    while (true) {
      final int shared = Arrays.mismatch(revisions, i, count, common, next, commonCount);
      if (shared < 0) {
        return size;
      }
      i += shared;
      next += shared;
      if (size == most) {
        return -1;
      }
      own[size++] = next == commonCount || i < count && revisions[i] < common[next]
          ? revisions[i++]
          : common[next++];
    }
  }

  /**
   * {@link #decode} into the start of an array that is used again.
   *
   * @param revisions room for the {@link #count} of the list, which is positive
   * @return whether the bytes are a packed history
   */
  public static boolean decodeInto(final MemorySegment source, final long from, final long end, final int count,
      final int[] revisions) {
    Arrays.fill(revisions, 0, count, 0);
    return decode(source, from, end, count, revisions);
  }

  /**
   * Append the packed history of the first {@code count} revisions of an array.
   *
   * @param target room for {@link #mostBytes} from {@code at} on
   * @return the end of the appended bytes
   */
  public static int append(final int[] revisions, final int count, final byte[] target, final int at) {
    final RevisionListCodec codec = ofThread();
    final int length = codec.encode(revisions, count);
    System.arraycopy(codec.bytes, 0, target, at, length);
    return at + length;
  }

  /** No list of so many revisions takes more bytes. */
  public static int mostBytes(final int count) {
    return LONGEST_VARINT * (count + 1);
  }

  /**
   * Put the high bits of a block's outliers where their revisions will be.
   *
   * @return their sum, or -1 when the positions do not ascend within the block or an outlier has no
   *         high bits
   */
  // Sonar S107: the operands of a hot path are passed one by one so that they stay in registers. An
  // operand object would cost a load at every use.
  @SuppressWarnings("java:S107")
  private static long putHighBits(final MemorySegment source, final long lane, final int width, final int count,
      final int lowWidth, final int[] revisions, final int from, final int size) {
    final long mask = (1L << width) - 1;
    long sum = 0;
    int previous = -1;
    for (int i = 0; i < count; i++) {
      final long outlier = BitUnpackSimd.decodeOneLoad(source, lane, width, mask, i);
      final int position = (int) outlier & BLOCK - 1;
      // An outlier has more bits than the lane holds, so some of these are not 0.
      if (position <= previous || position >= size || outlier < BLOCK) {
        return -1;
      }
      previous = position;
      final int high = (int) (outlier >>> POSITION_BITS) << lowWidth;
      revisions[from + position] = high;
      sum += high;
    }
    return sum;
  }

  /**
   * Turn the gaps of a block into its revisions. {@code revisions} holds the high bits of the
   * outliers there, and 0 for every other gap. One load serves as many gaps as a word holds, because
   * a lookup decodes the whole list.
   *
   * @param revision the revision in front of the block
   * @return the last revision of the block, which may be beyond an int
   */
  private static long addGaps(final MemorySegment source, final long lane, final int width, final int[] revisions,
      final int from, final int size, final long revision) {
    final long mask = (1L << width) - 1;
    long last = revision;
    int i = 0;
    if (width <= Byte.SIZE) {
      for (; i <= size - 8; i += 8) {
        final long gaps = source.get(LE.LONG, lane + (long) (i >>> 3) * width);
        final int at = from + i;
        last += (gaps & mask) + revisions[at] + 1;
        revisions[at] = (int) last;
        last += (gaps >>> width & mask) + revisions[at + 1] + 1;
        revisions[at + 1] = (int) last;
        last += (gaps >>> 2 * width & mask) + revisions[at + 2] + 1;
        revisions[at + 2] = (int) last;
        last += (gaps >>> 3 * width & mask) + revisions[at + 3] + 1;
        revisions[at + 3] = (int) last;
        last += (gaps >>> 4 * width & mask) + revisions[at + 4] + 1;
        revisions[at + 4] = (int) last;
        last += (gaps >>> 5 * width & mask) + revisions[at + 5] + 1;
        revisions[at + 5] = (int) last;
        last += (gaps >>> 6 * width & mask) + revisions[at + 6] + 1;
        revisions[at + 6] = (int) last;
        last += (gaps >>> 7 * width & mask) + revisions[at + 7] + 1;
        revisions[at + 7] = (int) last;
      }
      // Behind the last whole eight this may read the slack.
      for (long gaps = source.get(LE.LONG, lane + (long) (i >>> 3) * width); i < size; i++, gaps >>>= width) {
        last += (gaps & mask) + revisions[from + i] + 1;
        revisions[from + i] = (int) last;
      }
    } else if (width <= WIDEST_OF_FOUR) {
      for (; i <= size - 4; i += 4) {
        final int bit = i * width;
        final long gaps = source.get(LE.LONG, lane + (bit >>> 3)) >>> (bit & 7);
        final int at = from + i;
        last += (gaps & mask) + revisions[at] + 1;
        revisions[at] = (int) last;
        last += (gaps >>> width & mask) + revisions[at + 1] + 1;
        revisions[at + 1] = (int) last;
        last += (gaps >>> 2 * width & mask) + revisions[at + 2] + 1;
        revisions[at + 2] = (int) last;
        last += (gaps >>> 3 * width & mask) + revisions[at + 3] + 1;
        revisions[at + 3] = (int) last;
      }
    }
    for (; i < size; i++) {
      last += BitUnpackSimd.decodeOneLoad(source, lane, width, mask, i) + revisions[from + i] + 1;
      revisions[from + i] = (int) last;
    }
    return last;
  }

  /**
   * {@link #addGaps} for a block without outliers whose gaps have at most 8 bits: the usual one.
   */
  private static long addNarrowGaps(final MemorySegment source, final long lane, final int width, final int[] revisions,
      final int from, final int size, final long revision) {
    final long mask = (1L << width) - 1;
    long last = revision;
    // Eight gaps take whole bytes: as many as a gap has bits.
    long at = lane;
    int i = from;
    for (final int stop = from + (size & -8); i < stop; i += 8, at += width) {
      final long gaps = source.get(LE.LONG, at);
      last += (gaps & mask) + 1;
      revisions[i] = (int) last;
      last += (gaps >>> width & mask) + 1;
      revisions[i + 1] = (int) last;
      last += (gaps >>> 2 * width & mask) + 1;
      revisions[i + 2] = (int) last;
      last += (gaps >>> 3 * width & mask) + 1;
      revisions[i + 3] = (int) last;
      last += (gaps >>> 4 * width & mask) + 1;
      revisions[i + 4] = (int) last;
      last += (gaps >>> 5 * width & mask) + 1;
      revisions[i + 5] = (int) last;
      last += (gaps >>> 6 * width & mask) + 1;
      revisions[i + 6] = (int) last;
      last += (gaps >>> 7 * width & mask) + 1;
      revisions[i + 7] = (int) last;
    }
    // Behind the last whole eight this may read the slack.
    final int end = from + size;
    for (long gaps = source.get(LE.LONG, at); i < end; i++, gaps >>>= width) {
      last += (gaps & mask) + 1;
      revisions[i] = (int) last;
    }
    return last;
  }

  /**
   * Go on from {@code from} to {@code to} with revisions that grow by {@code step} in each period.
   */
  private static void repeat(final int[] revisions, final int from, final int to, final int period, final int step) {
    int distance = period;
    int growth = step;
    int i = from;
    // A revision that was stored just before is slow to load, so take the ones from some periods
    // before.
    while (distance < REPEAT_DISTANCE) {
      for (final int stop = Math.min(to, i + distance); i < stop; i++) {
        revisions[i] = revisions[i - distance] + growth;
      }
      distance <<= 1;
      growth <<= 1;
    }
    assert distance >= REPEAT_DISTANCE : "a repetition is copied from " + distance + " revisions before";
    for (; i < to; i++) {
      revisions[i] = revisions[i - distance] + growth;
    }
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
