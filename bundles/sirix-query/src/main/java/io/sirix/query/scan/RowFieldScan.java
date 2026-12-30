/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.ValueClass;
import io.sirix.settings.Constants;

import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

/**
 * What a scan needs from pages of rows (FMT-279), for one worker: the lanes of its fields, and the
 * slots of all records that no lane gives. The scan takes from the lanes what it can and goes on
 * with {@link #slots} as it does on a page of slots. So each record of the first field is seen
 * once, whatever the page is made of.
 */
final class RowFieldScan {

  private final int[] nameKeys;
  private final long pathNodeKey;
  // The view and all room for rows are made at the first page of rows: a scan of a store that has
  // none pays nothing for them.
  private @Nullable RowLanes lanes;
  private int groups;
  private boolean hasName;
  private int slotCount;
  private int[] slots = IntArrays.EMPTY_ARRAY;
  private int[] slotsOfRows = IntArrays.EMPTY_ARRAY;

  /**
   * For each row of the group that {@link #decode} was called for: a number, or a place in the
   * dictionary.
   */
  long[] values = LongArrays.EMPTY_ARRAY;
  private long[] rowsTaken = LongArrays.EMPTY_ARRAY;
  private long[] counted = LongArrays.EMPTY_ARRAY;
  /** How many rows have each text of a dictionary. */
  int[] counts = IntArrays.EMPTY_ARRAY;

  /** Sum, smallest and largest number of {@link #aggregate}. */
  long sum;
  long min;
  long max;

  private RowFieldScan(final int[] nameKeys, final long pathNodeKey) {
    this.nameKeys = nameKeys;
    this.pathNodeKey = pathNodeKey;
  }

  static RowFieldScan ofField(final int nameKey, final long pathNodeKey) {
    return new RowFieldScan(new int[] {nameKey}, pathNodeKey);
  }

  /**
   * A scan for the first of some fields, whose lanes also have the others of the same object.
   *
   * @param nameKeys is not copied
   */
  static RowFieldScan ofFields(final int[] nameKeys, final long pathNodeKey) {
    return new RowFieldScan(nameKeys, pathNodeKey);
  }

  private RowLanes makeRoom() {
    // One field needs no object, which can be in another row: a field that changed later has a row of
    // its own.
    final RowLanes made = nameKeys.length == 1
        ? RowLanes.ofField(nameKeys[0], pathNodeKey)
        : RowLanes.ofObject(nameKeys, pathNodeKey);
    rowsTaken = new long[Constants.NDP_NODE_COUNT >>> 6];
    counted = new long[Constants.NDP_NODE_COUNT >>> 6];
    lanes = made;
    return made;
  }

  // A filter needs neither of them, and has a scan for each of its threads.

  private void makeRoomForSlots() {
    slots = IntArrays.grow(slots, Constants.NDP_NODE_COUNT, 0);
  }

  /** For a value of each row of a group, or of so many as the rows of a page have together. */
  private void makeRoomForValues(final int most) {
    values = LongArrays.grow(values, most, 0);
  }

  /**
   * Go to a page.
   *
   * @return false for a page that has no rows, which this says nothing about
   */
  boolean open(final KeyValueLeafPage page) {
    return open(page, null);
  }

  /** As {@link #open(KeyValueLeafPage)} for one fragment of a page, of whose slots newer ones have some. */
  boolean open(final KeyValueLeafPage page, final long @Nullable [] hiddenSlots) {
    final RowPage rows = page.rows();
    if (rows == null) {
      return false;
    }
    final RowLanes view = lanes == null
        ? makeRoom()
        : lanes;
    groups = view.open(rows, hiddenSlots);
    Arrays.fill(counted, 0, groups + 63 >>> 6, 0);
    hasName = view.hasName();
    slotCount = view.otherCount();
    if (slotCount != 0) {
      makeRoomForSlots();
      System.arraycopy(view.others(), 0, slots, 0, slotCount);
    }
    final KeyValueLeafPage rest = page.slottedRest();
    if (rest != null) {
      // Slots of older or newer fragments in the slotted form. No row covers any of them.
      final int[] besideRows = rest.getObjectKeySlotsForNameKey(nameKeys[0]);
      hasName |= besideRows.length != 0;
      makeRoomForSlots();
      System.arraycopy(besideRows, 0, slots, slotCount, besideRows.length);
      slotCount += besideRows.length;
    }
    return true;
  }

  /** The lanes of the page, for whoever got {@code true} from {@link #open}. */
  RowLanes lanes() {
    final RowLanes view = lanes;
    if (view == null) {
      throw new IllegalStateException("No page of rows was opened");
    }
    return view;
  }

  int groups() {
    return groups;
  }

  /** Whether the page may have a field of the name on any path. */
  boolean hasName() {
    return hasName;
  }

  /** How many records have to be read one by one. */
  int slotCount() {
    return slotCount;
  }

  /**
   * The records to read one by one: those that no lane gives, and those that were {@link #leave left}
   * to it. Records of slotted fragments can be on another path than the one that is wanted.
   */
  int[] slots() {
    return slots;
  }

  /** Have the first field of all live rows of a group read one by one. */
  void leave(final int group) {
    lanes.fill(group, rowsTaken);
    leave(group, rowsTaken);
  }

  /** Have the first field of some rows of a group read one by one. */
  void leave(final int group, final long[] rows) {
    makeRoomForSlots();
    slotsOfRows = IntArrays.grow(slotsOfRows, lanes.rows(group), 0);
    lanes.slots(group, 0, slotsOfRows);
    final int count = lanes.rows(group);
    for (int row = 0; row < count; row++) {
      if ((rows[row >>> 6] >>> row & 1) != 0 && slotsOfRows[row] >= 0) {
        slots[slotCount++] = slotsOfRows[row];
      }
    }
  }

  /**
   * Put the numbers of the live rows of a group, which must be of a class of whole numbers, to the
   * front of {@link #values}.
   */
  int decode(final int group) {
    makeRoomForValues(lanes.rows(group));
    lanes.numbers(group, values);
    return keepLive(group);
  }

  /**
   * As {@link #decode} for a lane whose rows have texts of their own: the places of the texts in the
   * memory of the lanes, and in the high 32 bits their lengths.
   */
  int ownTexts(final int group) {
    makeRoomForValues(lanes.rows(group));
    lanes.ownTexts(group, values);
    return keepLive(group);
  }

  /**
   * Put texts to the front of {@link #values} among which is every one that a row of a group has for which {@link #isCounted}
   * is true from here on; see {@link RowLanes#textsOfPage}. To be called once, before anything is counted.
   *
   * @return how many
   */
  int textsOfPage() {
    makeRoomForValues(Constants.NDP_NODE_COUNT);
    return lanes.textsOfPage(values, counted);
  }

  /**
   * As {@link #open} and {@link #textsOfPage} for a page of which that is all that a scan needs.
   *
   * @return how many texts are in {@link #values}, or {@link RowLanes#NOT_KNOWN}
   */
  int textsOfWholePage(final KeyValueLeafPage page) {
    final RowPage rows = page.rows();
    if (rows == null || page.slottedRest() != null) {
      return RowLanes.NOT_KNOWN;
    }
    final RowLanes view = lanes == null
        ? makeRoom()
        : lanes;
    makeRoomForValues(Constants.NDP_NODE_COUNT);
    return view.textsOfWholePage(rows, values);
  }

  private int keepLive(final int group) {
    final int count = lanes.rows(group);
    if (lanes.liveCount(group) == count) {
      return count;
    }
    takeLive(group);
    return compress(count);
  }

  /** As {@link #decode}, but only the numbers in a range. */
  int decodeRange(final int group, final long low, final long high) {
    lanes.selectRange(group, low, high, rowsTaken);
    lanes.keepLive(group, rowsTaken);
    long any = 0;
    for (int word = 0; word < lanes.rows(group) + 63 >>> 6; word++) {
      any |= rowsTaken[word];
    }
    if (any == 0) {
      return 0;
    }
    makeRoomForValues(lanes.rows(group));
    lanes.numbers(group, values);
    return compress(lanes.rows(group));
  }

  private int compress(final int count) {
    int kept = 0;
    for (int word = 0; word < count + 63 >>> 6; word++) {
      for (long left = rowsTaken[word]; left != 0; left &= left - 1) {
        values[kept++] = values[(word << 6) + Long.numberOfTrailingZeros(left)];
      }
    }
    return kept;
  }

  /**
   * Fold the first numbers of {@link #values}.
   *
   * @return whether {@link #sum} is right; it can have left a {@code long} when a number is very
   *         large
   */
  boolean aggregate(final int count) {
    long total = 0;
    long smallest = Long.MAX_VALUE;
    long largest = Long.MIN_VALUE;
    for (int i = 0; i < count; i++) {
      final long value = values[i];
      total += value;
      smallest = Math.min(smallest, value);
      largest = Math.max(largest, value);
    }
    sum = total;
    min = smallest;
    max = largest;
    // Of 2^10 numbers up to 2^52 the sum stays far inside a long.
    return smallest >= -(1L << 52) && largest <= 1L << 52;
  }

  /**
   * Count the live rows for each text of a dictionary, into {@link #counts}: those of a group with a
   * dictionary, and those of all groups behind it that have the same one, for which
   * {@link #isCounted} is true from here on. So a text is looked at once in a page, however many
   * shapes its rows have. The lanes stay at the group.
   *
   * @return how many texts the dictionary has
   */
  int countTexts(final int group) {
    final int different = lanes.different();
    final long dictionary = lanes.dictionary();
    counts = IntArrays.grow(counts, different, 0);
    Arrays.fill(counts, 0, different, 0);
    addCounts(group);
    boolean moved = false;
    for (int other = group + 1; other < groups; other++) {
      if (lanes.liveCount(other) != 0 && !isCounted(other)) {
        moved = true;
        if (lanes.lane(other, 0) == ValueClass.TEXT && lanes.different() != 0 && lanes.dictionary() == dictionary) {
          addCounts(other);
          counted[other >>> 6] |= 1L << other;
        }
      }
    }
    if (moved) {
      lanes.lane(group, 0);
    }
    return different;
  }

  /** Whether the texts of a group were counted with those of a group in front of it. */
  boolean isCounted(final int group) {
    return (counted[group >>> 6] >>> group & 1) != 0;
  }

  private void addCounts(final int group) {
    makeRoomForValues(lanes.rows(group));
    lanes.codes(group, values);
    final int count = lanes.rows(group);
    if (lanes.liveCount(group) == count) {
      for (int row = 0; row < count; row++) {
        counts[(int) values[row]]++;
      }
    } else {
      takeLive(group);
      for (int row = 0; row < count; row++) {
        counts[(int) values[row]] += (int) (rowsTaken[row >>> 6] >>> row & 1);
      }
    }
  }

  /** Ask {@link #isTaken} for the live rows of a group. */
  void takeLive(final int group) {
    lanes.fill(group, rowsTaken);
    lanes.keepLive(group, rowsTaken);
  }

  boolean isTaken(final int row) {
    return (rowsTaken[row >>> 6] >>> row & 1) != 0;
  }
}
