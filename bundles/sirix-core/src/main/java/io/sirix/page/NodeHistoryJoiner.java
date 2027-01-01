/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.RevisionListCodec;

import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.ints.IntArrays;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;

/**
 * Finds long lists of a page that share most of their revisions and lets them share these
 * (FMT-244): nodes that were added at different times and have changed together since. A page
 * without such lists costs a look at their number and size and, if they are many and long, the
 * decoding of a few.
 */
final class NodeHistoryJoiner {

  /** Fewer lists, or shorter ones, cannot save enough to be worth a look. */
  private static final int LEAST_LISTS = 4;
  private static final int LEAST_AVERAGE_BYTES = 16;

  /** Lists that are compared to find out whether the page has the shape at all. */
  private static final int SAMPLES = 9;

  /** Two lists are alike when they share so many of their last revisions. */
  private static final int LAST_REVISIONS = 8;
  private static final int LEAST_SHARED = 4;

  /** How much longer than a list its common list may be, because every lookup decodes both. */
  private static final int LONGEST_COMMON = 2;

  /**
   * The most own revisions of a joined list: these and a share of its revisions, 1 / 2^shift. More
   * make a lookup slow and save little.
   */
  private static final int OWN_REVISIONS = 2;
  private static final int CLOSE_SHIFT = 4;
  private static final int FAR_SHIFT = 2;

  /** How many of the common lists that a page has, and how many new ones, are tried at most. */
  private static final int MOST_KNOWN = 2;
  private static final int MOST_ROUNDS = 4;

  /** A joined list has the number of its common list more to store. */
  private static final int BYTES_PER_JOIN = 1;
  /** The counts of the joined and the common lists, and the end of the common one. */
  private static final int BYTES_PER_COMMON = 6;

  /**
   * Record images that joining may bring into the slots of the page at most. A slot of a page under
   * modification holds its own part and the common list, and what finds no room there needs an
   * overflow page.
   */
  private static final int MOST_SLOT_BYTES = KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY / 4 * 3;

  /** The {@link #room} of a page whose slots were not counted yet. */
  private static final int NOT_COUNTED = Integer.MIN_VALUE;

  /** A decoded list, in memory that is used again. */
  private final class Revisions {
    private int[] of = {};
    /** How many there are, or -1 when the bytes of the list are damaged. */
    private int count;

    /**
     * Decode a list. Damage is for the lookup to report that asks for the list, and no reason to refuse
     * a commit of other nodes.
     */
    // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
    // block, far below the range of an int, so the int result is exact.
    @SuppressWarnings("java:S2184")
    private void decode(final MemorySegment source, final int from, final int bytes) {
      decoded++;
      count = RevisionListCodec.count(source, from, from + bytes);
      if (count > 0) {
        of = IntArrays.ensureCapacity(of, count, 0);
        if (!RevisionListCodec.decodeInto(source, from, from + bytes, count, of)) {
          count = -1;
        }
      }
    }

    private void add(final int revision) {
      if (count == of.length) {
        of = IntArrays.grow(of, count + 1);
      }
      of[count++] = revision;
    }
  }

  private final Revisions[] samples = new Revisions[SAMPLES];
  private final int[] cursors = new int[SAMPLES];

  /** The packed lists of the page. */
  private MemorySegment lists = MemorySegment.NULL;
  /** The long lists that are not joined yet. */
  private int[] left = {};
  private int lefts;

  private final Revisions list = new Revisions();
  private final Revisions common = new Revisions();
  /** The common list that the most lists have joined. */
  private final Revisions favourite = new Revisions();
  private byte[] commonPacked = {};
  private int[] own = {};

  /** The lists that join each common list, and the common lists with the most. */
  private int[] uses = {};
  private final int[] known = new int[MOST_KNOWN];
  private int knowns;

  /** The own parts found for a common list, one behind the other; 0 bytes for a list without one. */
  private byte[] owns = {};
  private int[] ownBytes = {};

  /** The slots of each list, and the bytes that the slots may still grow by. */
  private final int[] slotsOf = new int[PageLayout.SLOT_COUNT + 2];
  private int room;
  /** {@link #room} when the lists are joined for which an own part was found. */
  private int roomAfter;

  /** The lists that the last {@link #join} decoded. */
  private int decoded;

  NodeHistoryJoiner() {
    Arrays.setAll(samples, i -> new Revisions());
  }

  int decoded() {
    return decoded;
  }

  /**
   * Join the long lists of a page about to be written.
   *
   * @return whether it joined any
   */
  boolean join(final NodeHistoryEncoder page) {
    decoded = 0;
    final int longLists = page.longLists();
    final int commonsBefore = page.commons();
    if (commonsBefore == 0
        ? !isWorthALook(longLists, page.longBytes())
        : longLists == 0) {
      return false;
    }
    room = NOT_COUNTED;
    // Joining writes into this array and never replaces it.
    lists = MemorySegment.ofArray(page.packed());
    left = IntArrays.ensureCapacity(left, longLists, 0);
    ownBytes = IntArrays.ensureCapacity(ownBytes, longLists, 0);
    lefts = longLists;
    for (int i = 0; i < longLists; i++) {
      left[i] = page.longList(i);
    }
    chooseKnown(page, commonsBefore);
    // Most changes leave a list close to the common list that it had, and then nothing else is tried.
    joinKnown(page, CLOSE_SHIFT);
    for (int round = 0; round < MOST_ROUNDS && isWorthALook(lefts, bytesLeft(page)) && findCommon(page); round++) {
      if (!joinNew(page)) {
        break;
      }
    }
    joinKnown(page, FAR_SHIFT);
    return lefts < longLists;
  }

  private static boolean isWorthALook(final int lists, final int bytes) {
    return lists >= LEAST_LISTS && bytes >= lists * LEAST_AVERAGE_BYTES;
  }

  private int bytesLeft(final NodeHistoryEncoder page) {
    int bytes = 0;
    for (int i = 0; i < lefts; i++) {
      bytes += page.packedBytes(left[i]);
    }
    return bytes;
  }

  /** The common lists that the most lists of the page have joined; of equal ones the first. */
  private void chooseKnown(final NodeHistoryEncoder page, final int commons) {
    knowns = 0;
    if (commons == 0) {
      return;
    }
    uses = IntArrays.ensureCapacity(uses, commons + 1, 0);
    Arrays.fill(uses, 0, commons + 1, 0);
    page.countJoined(uses);
    for (int commonList = 1; commonList <= commons; commonList++) {
      int at = Math.min(knowns, MOST_KNOWN - 1);
      if (knowns == MOST_KNOWN && uses[commonList] <= uses[known[at]]) {
        continue;
      }
      for (; at > 0 && uses[known[at - 1]] < uses[commonList]; at--) {
        known[at] = known[at - 1];
      }
      known[at] = commonList;
      knowns = Math.min(knowns + 1, MOST_KNOWN);
    }
  }

  /**
   * Take the revisions that most of some lists share for the common list, when two of them are alike
   * and the lists it is made of are close enough to join it.
   */
  private boolean findCommon(final NodeHistoryEncoder page) {
    final int count = Math.min(SAMPLES, lefts);
    // Every second sample first: on most pages no two are alike, and then the others are not decoded.
    final int first = count + 1 >>> 1;
    for (int i = 0; i < first; i++) {
      decodeSample(page, i, 2 * i, count);
    }
    if (alikes(first) == 0) {
      return false;
    }
    for (int i = first; i < count; i++) {
      decodeSample(page, i, 2 * (i - first) + 1, count);
    }
    final int alikes = alikes(count);
    takeRevisionsOfMost(alikes);
    return isWorthIt(page, alikes);
  }

  /** Decode the list at one of {@code places} places that are spread over the lists that are left. */
  private void decodeSample(final NodeHistoryEncoder page, final int sample, final int place, final int places) {
    final int sampled = left[(int) ((long) place * (lefts - 1) / (places - 1))];
    samples[sample].decode(lists, page.packedAt(sampled), page.packedBytes(sampled));
  }

  /** The first samples that are like the one that most of them are like, one bit each; 0 for none. */
  private int alikes(final int count) {
    int most = 0;
    int alikes = 0;
    for (int i = 0; i < count; i++) {
      int alike = 0;
      for (int k = 0; k < count; k++) {
        if (k != i && isAlike(samples[i], samples[k])) {
          alike |= 1 << k;
        }
      }
      if (Integer.bitCount(alike) > most) {
        most = Integer.bitCount(alike);
        alikes = alike | 1 << i;
      }
    }
    return alikes;
  }

  /**
   * Whether the lists that a common list is made of can join it, and with at most half as many own
   * revisions as the favourite leaves them. Otherwise nodes that drift apart would bring a common
   * list more with every few commits, each nearly the same.
   */
  private boolean isWorthIt(final NodeHistoryEncoder page, final int chosen) {
    if (knowns > 0) {
      decodeKnown(page, known[0], favourite);
    }
    int close = 0;
    int ownRevisions = 0;
    int before = 0;
    for (int rest = chosen; rest != 0; rest &= rest - 1) {
      final Revisions sample = samples[Integer.numberOfTrailingZeros(rest)];
      final int split = split(sample, common, FAR_SHIFT);
      if (split > 0) {
        close++;
        ownRevisions += split;
        final int splitBefore = knowns == 0
            ? -1
            : split(sample, favourite, FAR_SHIFT);
        before += splitBefore > 0
            ? splitBefore
            : sample.count;
      }
    }
    return close >= 2 && 2 * close >= Integer.bitCount(chosen) && 2 * ownRevisions <= before;
  }

  private static boolean isAlike(final Revisions one, final Revisions another) {
    final int[] ones = one.of;
    final int[] others = another.of;
    int i = one.count - 1;
    int k = another.count - 1;
    // A list that could not be decoded has no last revisions.
    final int stop = Math.max(i - LAST_REVISIONS, -1);
    final int otherStop = Math.max(k - LAST_REVISIONS, -1);
    int shared = 0;
    while (i > stop && k > otherStop) {
      final int difference = ones[i] - others[k];
      if (difference == 0) {
        shared++;
        i--;
        k--;
      } else if (difference > 0) {
        i--;
      } else {
        k--;
      }
    }
    return shared >= LEAST_SHARED;
  }

  /** The common list: what at least half of the chosen samples have behind their first revision. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void takeRevisionsOfMost(final int chosen) {
    Arrays.fill(cursors, 0);
    common.count = 0;
    while (true) {
      int revision = Integer.MAX_VALUE;
      boolean more = false;
      for (int rest = chosen; rest != 0; rest &= rest - 1) {
        final int i = Integer.numberOfTrailingZeros(rest);
        if (cursors[i] < samples[i].count) {
          revision = Math.min(revision, samples[i].of[cursors[i]]);
          more = true;
        }
      }
      if (!more) {
        return;
      }
      int started = 0;
      int have = 0;
      for (int rest = chosen; rest != 0; rest &= rest - 1) {
        final int i = Integer.numberOfTrailingZeros(rest);
        final int cursor = cursors[i];
        if (cursor > 0) {
          started++;
        }
        if (cursor < samples[i].count && samples[i].of[cursor] == revision) {
          cursors[i]++;
          if (cursor > 0) {
            have++;
          }
        }
      }
      if (have > 0 && 2 * have >= started) {
        common.add(revision);
      }
    }
  }

  /**
   * Join all lists that gain by the common list just found, unless they gain less than it costs.
   *
   * @return whether it joined any
   */
  private boolean joinNew(final NodeHistoryEncoder page) {
    commonPacked = ByteArrays.ensureCapacity(commonPacked, RevisionListCodec.mostBytes(common.count), 0);
    final int bytes = RevisionListCodec.append(common.of, common.count, commonPacked, 0);
    if (splitAll(page, bytes, FAR_SHIFT) <= bytes + BYTES_PER_COMMON) {
      return false;
    }
    page.addCommon(commonPacked, bytes);
    joinSplit(page, page.commons());
    return true;
  }

  /** Join the lists that gain by one of the common lists that the page has anyway. */
  private void joinKnown(final NodeHistoryEncoder page, final int shift) {
    for (int i = 0; i < knowns && lefts > 0; i++) {
      decodeKnown(page, known[i], common);
      splitAll(page, page.commonBytes(known[i]), shift);
      joinSplit(page, known[i]);
    }
  }

  private static void decodeKnown(final NodeHistoryEncoder page, final int number, final Revisions into) {
    into.decode(MemorySegment.ofArray(page.commonPacked()), page.commonAt(number), page.commonBytes(number));
  }

  /**
   * Split a list into its {@link #own} part and a common list.
   *
   * @return the number of its own revisions, or -1 if it is too far from the common list or one of
   *         the two is damaged
   */
  private int split(final Revisions whole, final Revisions shared, final int shift) {
    if (whole.count < 0 || shared.count < 0 || shared.count > LONGEST_COMMON * whole.count) {
      return -1;
    }
    final int most = OWN_REVISIONS + (whole.count >> shift);
    own = IntArrays.ensureCapacity(own, most, 0);
    return RevisionListCodec.split(whole.of, whole.count, shared.of, shared.count, own, most);
  }

  /**
   * Encode the own part of each list that is left and gains by the common list.
   *
   * @return the bytes that they gain together, without those of the common list
   */
  private int splitAll(final NodeHistoryEncoder page, final int commonBytes, final int shift) {
    if (room == NOT_COUNTED) {
      room = MOST_SLOT_BYTES - page.countSlots(slotsOf);
    }
    roomAfter = room;
    int gain = 0;
    int end = 0;
    for (int i = 0; i < lefts; i++) {
      ownBytes[i] = 0;
      final int bytes = page.packedBytes(left[i]);
      list.decode(lists, page.packedAt(left[i]), bytes);
      final int ownCount = split(list, common, shift);
      if (ownCount < 0) {
        continue;
      }
      owns = ByteArrays.grow(owns, end + RevisionListCodec.mostBytes(ownCount), end);
      final int length = RevisionListCodec.append(own, ownCount, owns, end) - end;
      final int growth = slotsOf[left[i]] * Math.max(Short.BYTES + length + commonBytes - bytes, 0);
      if (length + BYTES_PER_JOIN < bytes && length + commonBytes <= NodeHistoryFrame.MAX_JOINED_BYTES
          && (growth == 0 || growth <= roomAfter)) {
        roomAfter -= growth;
        gain += bytes - length - BYTES_PER_JOIN;
        ownBytes[i] = length;
        end += length;
      }
    }
    return gain;
  }

  /** Join the lists for which {@link #splitAll} found an own part, and keep the others. */
  private void joinSplit(final NodeHistoryEncoder page, final int number) {
    int from = 0;
    int kept = 0;
    for (int i = 0; i < lefts; i++) {
      if (ownBytes[i] == 0) {
        left[kept++] = left[i];
      } else {
        page.join(left[i], owns, from, ownBytes[i], number);
        from += ownBytes[i];
      }
    }
    lefts = kept;
    room = roomAfter;
  }
}
