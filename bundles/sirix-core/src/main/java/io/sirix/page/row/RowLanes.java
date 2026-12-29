/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Objects;

/**
 * The column view of a page of rows (FMT-274): the values of a few fields as lanes. A scan keeps one of these for each of
 * its threads, says which fields it wants, and goes from page to page with {@link #open}.
 *
 * <p>
 * The rows of a page that have one shape and one body are a <em>group</em>. A shape says once for all of them which
 * record has a field, so a page is asked shape by shape and not slot by slot, and a page of which no shape has the first
 * field is left after its shapes. Rows are numbered from 0 in each group, in the order of their slots. A field of a
 * group is one lane: a number, a boolean or a time of row <em>r</em> is {@code base + code(r) * divisor}, a text is in the
 * dictionary of its column at {@code code(r)} or among the texts of its row.
 *
 * <p>
 * Lanes answer only for rows of which everything that was asked for is live and in the row. The records of the first
 * field in all other rows are {@link #others}, to be read one by one. What the page has beside its rows, slotted
 * fragments and records that are nowhere but in an overflow page, is not seen here.
 *
 * <p>
 * Nothing is allocated for a page once the arrays have the size of the largest one. Not safe for use by several threads.
 */
public final class RowLanes {

  /** The field is in no row of the group: it is missing from their objects. */
  public static final int MISSING = -1;

  private static final int WORDS = RowRecords.SLOTS >>> 6;
  private static final int FIRST_TEMPLATES = 64;
  private static final int FIRST_GROUPS = 16;
  /** What a template says of a shape: that it does not have the first field, or has it but not as a lane needs it. */
  private static final int NO_FIELD = -1;
  private static final int ONE_BY_ONE = -2;

  private final int fields;
  private final int[] names;
  private final long[] paths;
  private final boolean ofOneObject;

  // What is known of the shapes of a table, by the first long of a shape: the span of records that must be live, then
  // the record of each field.
  private long[] entries = new long[0];
  private int[] templateKeys = new int[2 * FIRST_TEMPLATES];
  private int[] templateRecords;
  private int templates;
  /** How many of them have the first field, and so a place in the array of records. */
  private int templatesWithField;
  private final int templateInts;

  private @Nullable RowPage opened;
  private long body;
  private int groups;
  private int[] shapes = new int[FIRST_GROUPS];
  private int[] template = new int[FIRST_GROUPS];
  private int[] rows = new int[FIRST_GROUPS];
  private int[] live = new int[FIRST_GROUPS];
  private long[] liveRows = new long[FIRST_GROUPS * WORDS];
  private int[] groupOfShape = new int[FIRST_GROUPS];
  private final int[] others = new int[RowRecords.SLOTS];
  private int otherCount;

  // The lane that was asked for last.
  private long base;
  private long divisor;
  private long firstBit;
  private int stride;
  private int width;
  private int valueClass;
  private long texts;
  private long reference;

  private final long[] codes = new long[RowRecords.SLOTS];

  /**
   * A view for one field, whose values are taken wherever the field itself is live.
   *
   * @param nameKey the name key of the field
   * @param pathNodeKey its path node key, or -1 for the fields of this name on any path
   */
  public static RowLanes ofField(final int nameKey, final long pathNodeKey) {
    return new RowLanes(new int[] {nameKey}, new long[] {pathNodeKey}, false);
  }

  /**
   * A view for several fields of one object, which are taken from the lanes only when the row has the object and all of
   * its fields and all of them are live.
   *
   * @param nameKeys the name keys; the first field is the one whose records are counted, the others may be missing from an object
   * @param firstPathNodeKey the path node key of the first field, or -1 for any
   */
  public static RowLanes ofObject(final int[] nameKeys, final long firstPathNodeKey) {
    final long[] paths = new long[nameKeys.length];
    Arrays.fill(paths, -1);
    paths[0] = firstPathNodeKey;
    return new RowLanes(nameKeys.clone(), paths, true);
  }

  private RowLanes(final int[] names, final long[] paths, final boolean ofOneObject) {
    Objects.checkIndex(0, names.length);
    this.fields = names.length;
    this.names = names;
    this.paths = paths;
    this.ofOneObject = ofOneObject;
    this.templateInts = 2 + fields;
    this.templateRecords = new int[FIRST_TEMPLATES * templateInts];
  }

  /**
   * Go to a page.
   *
   * @return how many groups have the first field
   */
  public int open(final RowPage next) {
    opened = next;
    groups = 0;
    otherCount = 0;
    if (entries != next.entries()) {
      // Another table can have other shapes at the same place.
      entries = next.entries();
      templates = 0;
      templatesWithField = 0;
      Arrays.fill(templateKeys, 0);
    }
    final int usedShapes = next.usedShapes();
    boolean found = false;
    for (int shape = 0; shape < usedShapes; shape++) {
      final int known = templateOf((int) next.word(next.shapeAt(shape)));
      if (known == NO_FIELD) {
        continue;
      }
      if (!found) {
        found = true;
        prepare(usedShapes);
      }
      addGroup(shape, known);
    }
    if (found) {
      findRows(usedShapes);
    }
    return groups;
  }

  private RowPage page() {
    final RowPage page = opened;
    if (page == null) {
      throw new IllegalStateException("No page is open");
    }
    return page;
  }

  private void prepare(final int usedShapes) {
    if (groupOfShape.length < usedShapes) {
      groupOfShape = new int[Math.max(usedShapes, 2 * groupOfShape.length)];
    }
    Arrays.fill(groupOfShape, 0, usedShapes, NO_FIELD);
  }

  private void addGroup(final int shape, final int known) {
    if (groups == shapes.length) {
      final int larger = 2 * groups;
      shapes = Arrays.copyOf(shapes, larger);
      template = Arrays.copyOf(template, larger);
      rows = Arrays.copyOf(rows, larger);
      live = Arrays.copyOf(live, larger);
      liveRows = Arrays.copyOf(liveRows, larger * WORDS);
    }
    groupOfShape[shape] = groups;
    shapes[groups] = shape;
    template[groups] = known;
    rows[groups] = 0;
    live[groups] = 0;
    groups++;
  }

  // ==================== WHAT IS KNOWN OF A SHAPE ====================

  /** Where in {@link #templateRecords} the template of a shape is, or {@link #NO_FIELD}. */
  private int templateOf(final int firstLong) {
    final int mask = templateKeys.length / 2 - 1;
    int slot = (firstLong / ShapeEntry.LONGS) * 0x9E37_79B1 >>> 7 & mask;
    for (int key; (key = templateKeys[2 * slot]) != 0; slot = slot + 1 & mask) {
      if (key == firstLong + 1) {
        return templateKeys[2 * slot + 1];
      }
    }
    if (2 * (templates + 1) > mask) {
      return makeRoomAndAdd(firstLong);
    }
    templates++;
    templateKeys[2 * slot] = firstLong + 1;
    return templateKeys[2 * slot + 1] = makeTemplate(firstLong);
  }

  private int makeRoomAndAdd(final int firstLong) {
    final int[] old = templateKeys;
    templateKeys = new int[2 * old.length];
    final int mask = templateKeys.length / 2 - 1;
    for (int i = 0; i < old.length; i += 2) {
      if (old[i] != 0) {
        int slot = ((old[i] - 1) / ShapeEntry.LONGS) * 0x9E37_79B1 >>> 7 & mask;
        while (templateKeys[2 * slot] != 0) {
          slot = slot + 1 & mask;
        }
        templateKeys[2 * slot] = old[i];
        templateKeys[2 * slot + 1] = old[i + 1];
      }
    }
    return templateOf(firstLong);
  }

  private int recordsOf(final int firstLong) {
    final RowPage page = page();
    final ShapeTable table = page.shapes();
    int low = 0;
    int high = table.size() - 1;
    while (low < high) {
      final int middle = low + high >>> 1;
      if (table.firstLong(middle) < firstLong) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return table.records(low);
  }

  private int makeTemplate(final int firstLong) {
    final int records = recordsOf(firstLong);
    int first = NO_FIELD;
    boolean repeated = false;
    for (int record = 0; record < records; record++) {
      if (isField(firstLong, record, 0)) {
        repeated |= first != NO_FIELD;
        first = record;
      }
    }
    if (first == NO_FIELD) {
      return NO_FIELD;
    }
    final int at = templatesWithField++ * templateInts;
    if (templateRecords.length < at + templateInts) {
      templateRecords = Arrays.copyOf(templateRecords, 2 * templateRecords.length);
    }
    templateRecords[at + 2] = first;
    templateRecords[at] = first;
    templateRecords[at + 1] = first;
    final boolean asLane = !repeated && !ValueClass.isOverflow(valueClass(firstLong, first))
        && (!ofOneObject || findObject(firstLong, records, first, at));
    if (!asLane) {
      templateRecords[at] = ONE_BY_ONE;
    }
    return at;
  }

  private boolean isField(final int firstLong, final int record, final int field) {
    final int at = firstLong + record * ShapeEntry.LONGS;
    return ShapeEntry.nameKey(entries[at + ShapeEntry.NAME]) == names[field]
        && RowRecordKinds.has(ShapeEntry.kind(entries[at]), RowRecordKinds.NAME)
        && (paths[field] == -1 || ShapeEntry.pathNodeKey(entries[at]) == paths[field]);
  }

  private int valueClass(final int firstLong, final int record) {
    return ShapeEntry.valueClass(entries[firstLong + record * ShapeEntry.LONGS]);
  }

  /**
   * Follow the children of the object that has the first field. It is one for the lanes when all of them are records of
   * the shape, one behind the other, and no name of a field that is wanted comes twice.
   */
  private boolean findObject(final int firstLong, final int records, final int first, final int at) {
    for (int field = 1; field < fields; field++) {
      templateRecords[at + 2 + field] = MISSING;
    }
    final int parent = ShapeEntry.parent(entries[firstLong + first * ShapeEntry.LONGS + ShapeEntry.NAME]);
    if (parent <= ShapeEntry.IN_LANE || parent >= 0 || first + parent < 0) {
      return false;
    }
    final int object = first + parent;
    int last = object;
    int next = ShapeEntry.firstChild(entries[firstLong + object * ShapeEntry.LONGS + ShapeEntry.LINKS]);
    int child = object;
    while (next != ShapeEntry.NONE) {
      if (next <= 0 || child + next >= records) {
        return false; // listed, or on the way back, or not in this row
      }
      child += next;
      last = child;
      for (int field = 1; field < fields; field++) {
        if (isField(firstLong, child, field)) {
          if (templateRecords[at + 2 + field] != MISSING || ValueClass.isOverflow(valueClass(firstLong, child))) {
            return false;
          }
          templateRecords[at + 2 + field] = child;
        }
      }
      next = ShapeEntry.rightSibling(entries[firstLong + child * ShapeEntry.LONGS + ShapeEntry.NAME]);
    }
    templateRecords[at] = object;
    templateRecords[at + 1] = last;
    return last >= first;
  }

  // ==================== THE ROWS OF THE GROUPS ====================

  private void findRows(final int usedShapes) {
    final RowPage page = page();
    if (usedShapes == 1 && page.fragments() == 1 && templateRecords[template[0]] != ONE_BY_ONE) {
      // The body says how many rows it has. If the page covers the slots of all of them, all are live.
      final long lanesAndBody = page.word(page.shapeAt(0) + (long) Long.BYTES);
      final int all = ((int) (page.word(lanesAndBody >>> 32) >>> RowPageLayout.ROWS_SHIFT) & RowPageLayout.TEN_BITS) + 1;
      if (page.coveredSlots() == all * recordsOf((int) page.word(page.shapeAt(0)))) {
        rows[0] = all;
        live[0] = all;
        return;
      }
    }
    Arrays.fill(liveRows, 0, groups * WORDS, 0);
    for (int slot = 0; slot < RowRecords.SLOTS;) {
      final long run = page.run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      final int last = RowPage.last(run);
      final int group = groupOfShape[RowPage.shape(run)];
      if (group != NO_FIELD) {
        addRun(run, group, slot, last);
      }
      slot = last + 1;
    }
  }

  private void addRun(final long run, final int group, final int from, final int last) {
    final int at = template[group];
    final int rowSlot = RowPage.rowSlot(run);
    final int first = templateRecords[at];
    if (first == ONE_BY_ONE) {
      addOthers(run, from, last);
      return;
    }
    if (from <= rowSlot + first && last >= rowSlot + templateRecords[at + 1]) {
      final int rank = RowPage.rank(run);
      liveRows[group * WORDS + (rank >>> 6)] |= 1L << rank;
      live[group]++;
      rows[group] = Math.max(rows[group], rank + 1);
    } else {
      final int slot = rowSlot + templateRecords[at + 2];
      if (from <= slot && slot <= last) {
        others[otherCount++] = slot;
      }
    }
  }

  /** The records of the first field in a run whose shape has it more than once, or not in a lane. */
  private void addOthers(final long run, final int from, final int last) {
    final RowPage page = page();
    final int firstLong = (int) page.word(page.shapeAt(RowPage.shape(run)));
    final int rowSlot = RowPage.rowSlot(run);
    for (int slot = from; slot <= last; slot++) {
      if (isField(firstLong, slot - rowSlot, 0)) {
        others[otherCount++] = slot;
      }
    }
  }

  /** How many records of the first field have to be read one by one. */
  public int otherCount() {
    return otherCount;
  }

  /** Their slots, in ascending order; the first {@link #otherCount} are of this page. */
  public int[] others() {
    return others;
  }

  /** The rows of a group, live or not: as many codes its lanes have. */
  public int rows(final int group) {
    return rows[group];
  }

  /** How many rows of a group are live. */
  public int liveCount(final int group) {
    return live[group];
  }

  /**
   * The slots of a field, for who needs to know which record a value belongs to. Walks the rows of the page once.
   *
   * @param target gets a slot for each row of the group, or -1 for one that is not live
   */
  public void slots(final int group, final int field, final int[] target) {
    final RowPage page = page();
    final int record = templateRecords[template[group] + 2 + field];
    final int firstRecord = templateRecords[template[group]];
    final int lastRecord = templateRecords[template[group] + 1];
    Arrays.fill(target, 0, rows[group], -1);
    if (record == MISSING) {
      return;
    }
    for (int slot = 0; slot < RowRecords.SLOTS;) {
      final long run = page.run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      final int last = RowPage.last(run);
      final int rowSlot = RowPage.rowSlot(run);
      if (RowPage.shape(run) == shapes[group] && slot <= rowSlot + firstRecord && last >= rowSlot + lastRecord) {
        target[RowPage.rank(run)] = rowSlot + record;
      }
      slot = last + 1;
    }
  }

  /** Take the rows that are not live out of a bitmap with a bit for each row of a group. */
  public void keepLive(final int group, final long[] bitmap) {
    if (live[group] == rows[group]) {
      return;
    }
    final int words = rows[group] + 63 >>> 6;
    for (int word = 0; word < words; word++) {
      bitmap[word] &= liveRows[group * WORDS + word];
    }
  }

  // ==================== THE LANE OF A FIELD ====================

  /** The record kind of a field in the rows of a group, or {@link #MISSING}. */
  public int kind(final int group, final int field) {
    final RowPage page = page();
    final int record = templateRecords[template[group] + 2 + field];
    return record == MISSING
        ? MISSING
        : ShapeEntry.kind(entries[(int) page.word(page.shapeAt(shapes[group])) + record * ShapeEntry.LONGS]);
  }

  /**
   * Go to the lane of a field, which the methods below read.
   *
   * @return its value class; {@link ValueClass#NONE} for a field that has no value, as null, an object or an array;
   *         {@link #MISSING} for one that the objects of the group do not have
   */
  public int lane(final int group, final int field) {
    final RowPage page = page();
    final int record = templateRecords[template[group] + 2 + field];
    if (record == MISSING) {
      return valueClass = MISSING;
    }
    final long shape = page.shapeAt(shapes[group]);
    final long entryAndValues = page.word(shape);
    final long head = entries[(int) entryAndValues + record * ShapeEntry.LONGS];
    valueClass = ShapeEntry.valueClass(head);
    if (valueClass == ValueClass.NONE) {
      return valueClass;
    }
    final int value = (int) (entryAndValues >>> 32) + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
    body = page.word(shape + Long.BYTES) >>> 32;
    reference = RowPage.reference(valueClass, value, (int) body, 0);
    texts = page.word(value);
    base = texts;
    final long where = page.word(value + (long) Long.BYTES);
    firstBit = (body << 3) + (where & RowPage.BIT_MASK);
    stride = (int) (where >>> RowPage.VALUE_STRIDE_SHIFT) & RowPage.SEVEN_BITS;
    width = (int) (where >>> RowPage.VALUE_WIDTH_SHIFT) & RowPage.SEVEN_BITS;
    divisor = Math.max(1, where >>> RowPage.VALUE_DIVISOR_SHIFT);
    return valueClass;
  }

  /**
   * The numbers of the lane, with those of rows that are not live: of integers, booleans and times as they are, of
   * class {@link ValueClass#DOUBLE} as bits.
   *
   * @param target gets a number for each row of the group
   */
  public void numbers(final int group, final long[] target) {
    final RowPage page = page();
    final int count = rows[group];
    if (isSafe()) {
      LaneKernels.decode(page.frame(), firstBit, stride, width, count, target);
      final long from = base;
      final long times = divisor;
      if (times == 1) {
        for (int row = 0; row < count; row++) {
          target[row] += from;
        }
      } else {
        for (int row = 0; row < count; row++) {
          target[row] = from + target[row] * times;
        }
      }
    } else {
      for (int row = 0; row < count; row++) {
        target[row] = page.number(reference | row);
      }
    }
  }

  /** Whether no code of the width of the lane can be a number that {@link RowPage#number} refuses. */
  private boolean isSafe() {
    if (width >= Long.SIZE - 1) {
      return false;
    }
    final long most = LaneKernels.mask(width);
    if (most != 0 && divisor > Long.MAX_VALUE / most) {
      return false;
    }
    final long largest = base + most * divisor;
    if (largest < base) {
      return false;
    }
    return valueClass == ValueClass.LONG || valueClass == ValueClass.DOUBLE
        || valueClass == ValueClass.INTEGER && base >= Integer.MIN_VALUE && largest <= Integer.MAX_VALUE;
  }

  /**
   * Which rows have a number in a range, for a lane of integers, booleans or times. The bounds become codes once; if no
   * code of this width lies in between, or all do, no value is read.
   *
   * @param low the smallest number
   * @param high the largest
   * @param target gets a bit for each row of the group, also for those that are not live
   */
  public void selectRange(final int group, final long low, final long high, final long[] target) {
    if (low > high || high < base) {
      clear(group, target);
      return;
    }
    // What is above the base is below 2^64, so differences are right without a sign.
    final long above = low <= base
        ? 0
        : Long.divideUnsigned(low - base - 1, divisor) + 1;
    selectCodes(group, above, Long.divideUnsigned(high - base, divisor), target);
  }

  private void selectCodes(final int group, final long low, final long high, final long[] target) {
    final RowPage page = page();
    final long largest = LaneKernels.mask(width);
    if (Long.compareUnsigned(low, largest) > 0 || Long.compareUnsigned(low, high) > 0) {
      clear(group, target);
    } else if (low == 0 && Long.compareUnsigned(high, largest) >= 0) {
      fill(group, target);
    } else {
      LaneKernels.select(page.frame(), firstBit, stride, width, rows[group], low, high, target);
    }
  }

  private void clear(final int group, final long[] target) {
    Arrays.fill(target, 0, rows[group] + 63 >>> 6, 0);
  }

  /** All rows of a group. */
  public void fill(final int group, final long[] target) {
    final int count = rows[group];
    Arrays.fill(target, 0, count + 63 >>> 6, -1L);
    if ((count & 63) != 0) {
      target[count >>> 6] = (1L << count) - 1;
    }
  }

  // ==================== TEXTS ====================

  /**
   * How many texts the dictionary of the lane has, or 0 when each row has its own. For a lane of class
   * {@link ValueClass#TEXT}, or of {@link ValueClass#NUMBER_BYTES}, whose texts are a tag and the bytes of a number.
   */
  public int different() {
    return texts < 0
        ? (int) (texts >>> RowPage.DIFFERENT_SHIFT) & RowPage.TEN_BITS
        : 0;
  }

  /** What two lanes with the same dictionary have in common, and no others of the page. */
  public long dictionary() {
    return texts ^ body << 1;
  }

  /** The memory of the texts. */
  public MemorySegment memory() {
    final RowPage page = page();
    return page.frame();
  }

  /** The place of a text of the dictionary in {@link #memory}, and in the high 32 bits its length. */
  public long textOfCode(final int code) {
    final RowPage page = page();
    final int offsetWidth = (int) (texts >>> RowPage.OFFSET_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    final long offset = (body + (texts & RowPage.PLACE_MASK) << 3) + (long) code * offsetWidth;
    final long mask = LaneKernels.mask(offsetWidth);
    final long start = page.word(offset >>> 3) >>> (offset & 7) & mask;
    final long next = offset + offsetWidth;
    final long end = page.word(next >>> 3) >>> (next & 7) & mask;
    return body + (texts >>> RowPage.TEXTS_SHIFT & RowPage.PLACE_MASK) + start | end - start << 32;
  }

  /** The place of the text of a row in {@link #memory}, and in the high 32 bits its length. */
  public long textOfRow(final int row) {
    final RowPage page = page();
    return page.findText(reference | row);
  }

  /** Write the text of a row of any class of texts and times; as {@link RowPage#copyText}. */
  public int copyText(final int row, final byte[] target) {
    final RowPage page = page();
    return page.copyText(reference | row, target);
  }

  /**
   * Which rows have a text of a set, for a lane with a dictionary.
   *
   * @param set a bit for each text of the dictionary
   * @param target gets a bit for each row of the group, also for those that are not live
   */
  public void selectTexts(final int group, final long[] set, final long[] target) {
    final int count = different();
    int first = -1;
    int last = -1;
    int size = 0;
    for (int word = 0; word < count + 63 >>> 6; word++) {
      final long there = set[word];
      if (there != 0) {
        first = first < 0
            ? (word << 6) + Long.numberOfTrailingZeros(there)
            : first;
        last = (word << 6) + 63 - Long.numberOfLeadingZeros(there);
        size += Long.bitCount(there);
      }
    }
    if (size == 0) {
      clear(group, target);
      return;
    }
    if (last - first + 1 == size) {
      selectCodes(group, first, last, target);
      return;
    }
    final int all = rows[group];
    codes(group, codes);
    clear(group, target);
    for (int row = 0; row < all; row++) {
      final int code = (int) codes[row];
      target[row >>> 6] |= (set[code >>> 6] >>> code & 1) << row;
    }
  }

  /** The place of the text of each row in the dictionary. */
  public void codes(final int group, final long[] target) {
    final RowPage page = page();
    final int count = rows[group];
    LaneKernels.decode(page.frame(), firstBit, stride, width, count, target);
    final int different = different();
    for (int row = 0; row < count; row++) {
      if (target[row] >= different) {
        throw page.damage("a value names text " + target[row] + " of " + different);
      }
    }
  }
}
