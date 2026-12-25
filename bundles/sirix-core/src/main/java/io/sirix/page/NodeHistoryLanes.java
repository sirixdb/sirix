/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

/**
 * The counts and widths in the header of a node-history page (FMT-241) and where each lane starts,
 * relative to the first lane, the codes. Filled by {@link NodeHistoryEncoder} and by the reader of
 * a page.
 */
final class NodeHistoryLanes {

  /** Quarters of the page's slots, each with its own run count. */
  static final int QUARTERS = 4;

  /** Slots per quarter: a run's start fits one byte. */
  static final int QUARTER_SLOTS = PageLayout.SLOT_COUNT / QUARTERS;

  /** The longest list whose revisions are packed; a longer one is a packed history. */
  static final int MAX_SHORT_REVISIONS = 10;

  /** With more runs the starts are a map of the slots, which has this many bytes. */
  static final int MAX_LISTED_STARTS = PageLayout.SLOT_COUNT / Byte.SIZE;

  final int[] runCounts = new int[QUARTERS];
  boolean removed;
  int shortLists;
  int base;
  int firstWidth;
  int deltas;
  int deltaWidth;
  int longLists;
  int longBytes;
  /** Lists that say an own part and share a common list, and these common lists (FMT-244). */
  int joinedLists;
  int commonLists;

  int runs;
  int codeWidth;
  int endWidth;
  int firstsAt;
  int endsAt;
  int deltasAt;
  int startsAt;
  int longEndsAt;
  int longEndWidth;
  int commonNumbersAt;
  int commonNumberWidth;
  int longBytesAt;
  int length;

  /** Derive the widths, offsets and length that follow from the counts. */
  void layOut() {
    runs = 0;
    for (final int count : runCounts) {
      runs += count;
    }
    codeWidth = bits(largestCode());
    endWidth = bits(deltas);
    firstsAt = laneBytes(runs, codeWidth);
    endsAt = firstsAt + laneBytes(shortLists, firstWidth);
    deltasAt = endsAt + laneBytes(shortLists + 1, endWidth);
    startsAt = deltasAt + laneBytes(deltas, deltaWidth);
    longEndsAt = startsAt + Math.min(runs, MAX_LISTED_STARTS);
    longEndWidth = bits(longBytes);
    commonNumbersAt = longEndsAt + laneBytes(packedLists() + 1, longEndWidth);
    commonNumberWidth = bits(Math.max(commonLists - 1, 0));
    longBytesAt = commonNumbersAt + laneBytes(joinedLists, commonNumberWidth);
    length = longBytesAt + longBytes;
  }

  boolean hasStartMap() {
    return runs > MAX_LISTED_STARTS;
  }

  /** The largest code a run of the page can have; removed runs have it when the page has any. */
  int largestCode() {
    final int lists = shortLists + longLists + joinedLists;
    return removed
        ? lists + 1
        : lists;
  }

  /** The packed histories that the long ends count: long lists, own parts and common lists. */
  int packedLists() {
    return longLists + joinedLists + commonLists;
  }

  static int bits(final int value) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(value);
  }

  static int laneBytes(final int values, final int width) {
    return (values * width + Byte.SIZE - 1) >>> 3;
  }
}
