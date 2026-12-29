/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.KeyValueLeafPage;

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
  private static final int KEY_INTS = 3;
  /** What a template says of a shape: that it does not have the first field, or has it but not as a lane needs it. */
  private static final int NO_FIELD = -1;
  private static final int ONE_BY_ONE = -2;
  private static final int ON_ANOTHER_PATH = -3;

  private final int fields;
  private final int[] names;
  private final long[] paths;
  private final boolean ofOneObject;

  // What is known of the shapes of a table, by the first long of a shape: the span of records that must be live, then
  // the record of each field.
  private long[] entries = new long[0];
  /** A hash table: the first long of a shape plus 1, its template, and how many records it has. */
  private int[] templateKeys = new int[KEY_INTS * FIRST_TEMPLATES];
  private int[] templateRecords;
  /** The first long of the entry of each field, so that a page does not have to read the shape table again. */
  private long[] templateHeads;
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
  private int[] recordsOfShape = new int[FIRST_GROUPS];
  private final long[] runs = new long[RowRecords.SLOTS];
  private final int[] others = new int[RowRecords.SLOTS];
  private int otherCount;
  private boolean hasName;

  // The lane that was asked for last.
  private long base;
  private long divisor;
  private long firstBit;
  private int stride;
  private int width;
  private int valueClass;
  private long texts;
  private long where;
  private long reference;

  private final long[] codes = new long[RowRecords.SLOTS];
  private final long[] fronts = new long[RowRecords.SLOTS];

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
   * its fields, all of them are live, and no other field than the first is an array.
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
    this.templateHeads = new long[FIRST_TEMPLATES * templateInts];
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
    hasName = false;
    if (entries != next.entries()) {
      // Another table can have other shapes at the same place.
      entries = next.entries();
      templates = 0;
      templatesWithField = 0;
      Arrays.fill(templateKeys, 0);
    }
    final int usedShapes = next.usedShapes();
    if (groupOfShape.length < usedShapes) {
      groupOfShape = new int[Math.max(usedShapes, 2 * groupOfShape.length)];
      recordsOfShape = new int[groupOfShape.length];
    }
    boolean oneByOne = false;
    for (int shape = 0; shape < usedShapes; shape++) {
      final int key = keyOf((int) next.word(next.shapeAt(shape)));
      final int known = templateKeys[key + 1];
      recordsOfShape[shape] = templateKeys[key + 2];
      groupOfShape[shape] = NO_FIELD;
      if (known < 0) {
        hasName |= known == ON_ANOTHER_PATH;
        continue;
      }
      oneByOne |= templateRecords[known] == ONE_BY_ONE;
      addGroup(shape, known);
    }
    if (groups != 0) {
      hasName = true;
      if (oneByOne || !takeAllRows(usedShapes)) {
        findRows();
      }
    }
    return groups;
  }

  /** Whether some row of the page may have a field with the name of the first one, on any path. */
  public boolean hasName() {
    return hasName;
  }

  private RowPage page() {
    final RowPage page = opened;
    if (page == null) {
      throw new IllegalStateException("No page is open");
    }
    return page;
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

  /**
   * The place of a shape in {@link #templateKeys}. The int behind it says where in {@link #templateRecords} its template
   * is, or {@link #NO_FIELD}.
   */
  private int keyOf(final int firstLong) {
    final int mask = templateKeys.length / KEY_INTS - 1;
    int at = placeOf(firstLong, mask);
    for (int key; (key = templateKeys[KEY_INTS * at]) != 0; at = at + 1 & mask) {
      if (key == firstLong + 1) {
        return KEY_INTS * at;
      }
    }
    if (2 * (templates + 1) > mask) {
      makeRoom();
      return keyOf(firstLong);
    }
    final int records = recordsOf(firstLong);
    final int made = makeTemplate(firstLong, records);
    templates++;
    templateKeys[KEY_INTS * at] = firstLong + 1;
    templateKeys[KEY_INTS * at + 1] = made;
    templateKeys[KEY_INTS * at + 2] = records;
    return KEY_INTS * at;
  }

  private static int placeOf(final int firstLong, final int mask) {
    return (firstLong / ShapeEntry.LONGS) * 0x9E37_79B1 >>> 7 & mask;
  }

  private void makeRoom() {
    final int[] old = templateKeys;
    templateKeys = new int[2 * old.length];
    final int mask = templateKeys.length / KEY_INTS - 1;
    for (int from = 0; from < old.length; from += KEY_INTS) {
      if (old[from] != 0) {
        int at = placeOf(old[from] - 1, mask);
        while (templateKeys[KEY_INTS * at] != 0) {
          at = at + 1 & mask;
        }
        System.arraycopy(old, from, templateKeys, KEY_INTS * at, KEY_INTS);
      }
    }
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

  private int makeTemplate(final int firstLong, final int records) {
    int first = NO_FIELD;
    int without = NO_FIELD;
    boolean repeated = false;
    for (int record = 0; record < records; record++) {
      if (isNamed(firstLong, record, 0)) {
        if (isOnPath(firstLong, record, 0)) {
          repeated |= first != NO_FIELD;
          first = record;
        } else {
          without = ON_ANOTHER_PATH;
        }
      }
    }
    if (first == NO_FIELD) {
      return without;
    }
    final int at = templatesWithField++ * templateInts;
    if (templateRecords.length < at + templateInts) {
      templateRecords = Arrays.copyOf(templateRecords, 2 * templateRecords.length);
      templateHeads = Arrays.copyOf(templateHeads, templateRecords.length);
    }
    templateRecords[at + 2] = first;
    templateRecords[at] = first;
    templateRecords[at + 1] = first;
    final boolean asLane = !repeated && !ValueClass.isOverflow(valueClass(firstLong, first))
        && (!ofOneObject || findObject(firstLong, records, first, at));
    if (!asLane) {
      templateRecords[at] = ONE_BY_ONE;
      return at;
    }
    for (int field = 0; field < fields; field++) {
      final int record = templateRecords[at + 2 + field];
      if (record != MISSING) {
        templateHeads[at + 2 + field] = entries[firstLong + record * ShapeEntry.LONGS];
      }
    }
    return at;
  }

  private boolean isField(final int firstLong, final int record, final int field) {
    return isNamed(firstLong, record, field) && isOnPath(firstLong, record, field);
  }

  private boolean isNamed(final int firstLong, final int record, final int field) {
    final int at = firstLong + record * ShapeEntry.LONGS;
    return ShapeEntry.nameKey(entries[at + ShapeEntry.NAME]) == names[field]
        && RowRecordKinds.has(ShapeEntry.kind(entries[at]), RowRecordKinds.NAME);
  }

  private boolean isOnPath(final int firstLong, final int record, final int field) {
    return paths[field] == -1
        || ShapeEntry.pathNodeKey(entries[firstLong + record * ShapeEntry.LONGS]) == paths[field];
  }

  private int valueClass(final int firstLong, final int record) {
    return ShapeEntry.valueClass(entries[firstLong + record * ShapeEntry.LONGS]);
  }

  /**
   * Follow the children of the object that has the first field. It is one for the lanes when all of them are records of
   * the shape, one behind the other, and no name of a field that is wanted comes twice. Nor may one be an array: what a
   * comparison with an array says depends on its elements.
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
          if (templateRecords[at + 2 + field] != MISSING || ValueClass.isOverflow(valueClass(firstLong, child))
              || ShapeEntry.kind(entries[firstLong + child * ShapeEntry.LONGS]) == RowRecordKinds.NAMED_ARRAY) {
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

  /**
   * Take the number of rows of each group from the codes of the shapes, which stand behind the header of the body: one
   * cache line for most pages, where the runs of a page of a few large rows are in as many lines as it has blocks.
   *
   * @return false if a row of the page is not live, or the page has several bodies
   */
  private boolean takeAllRows(final int usedShapes) {
    final RowPage page = page();
    if (page.fragments() != 1) {
      return false;
    }
    final long bodyAt = page.word(page.shapeAt(0) + (long) Long.BYTES) >>> 32;
    final long header = page.word(bodyAt);
    if (((int) (header >>> RowPageLayout.SHAPES_SHIFT) & RowPageLayout.TEN_BITS) + 1 != usedShapes) {
      return false; // all rows of a shape are gone
    }
    final int all = ((int) (header >>> RowPageLayout.ROWS_SHIFT) & RowPageLayout.TEN_BITS) + 1;
    if (usedShapes == 1) {
      if (page.coveredSlots() != all * recordsOfShape[0]) {
        return false;
      }
      rows[0] = all;
      live[0] = all;
      return true;
    }
    final int codeWidth = Integer.SIZE - Integer.numberOfLeadingZeros(usedShapes - 1);
    final long codesAt = bodyAt + RowPageLayout.HEADER_BYTES + (long) usedShapes * RowPageLayout.SHAPE_NUMBER_BYTES;
    LaneKernels.decode(page.frame(), codesAt << 3, codeWidth, codeWidth, all, runs);
    int covered = 0;
    for (int row = 0; row < all; row++) {
      covered += recordsOfShape[(int) runs[row]];
    }
    if (page.coveredSlots() != covered) {
      return false;
    }
    // Every row is there, so the shapes have the numbers that they have in the body.
    for (int row = 0; row < all; row++) {
      final int group = groupOfShape[(int) runs[row]];
      if (group != NO_FIELD) {
        rows[group]++;
      }
    }
    System.arraycopy(rows, 0, live, 0, groups);
    return true;
  }

  private void findRows() {
    final RowPage page = page();
    Arrays.fill(liveRows, 0, groups * WORDS, 0);
    final int count = page.copyRuns(runs);
    for (int i = 0; i < count; i++) {
      final long run = runs[i];
      final int group = groupOfShape[RowPage.shape(run)];
      if (group != NO_FIELD) {
        addRun(run, group, RowPage.first(run), RowPage.last(run));
      }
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
    final int count = page.copyRuns(runs);
    for (int i = 0; i < count; i++) {
      final long run = runs[i];
      final int rowSlot = RowPage.rowSlot(run);
      if (RowPage.shape(run) == shapes[group] && RowPage.first(run) <= rowSlot + firstRecord
          && RowPage.last(run) >= rowSlot + lastRecord) {
        target[RowPage.rank(run)] = rowSlot + record;
      }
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
    final int at = template[group] + 2 + field;
    return templateRecords[at] == MISSING
        ? MISSING
        : ShapeEntry.kind(templateHeads[at]);
  }

  /** The path node key of a field that the rows of a group have. */
  public int pathNodeKey(final int group, final int field) {
    return ShapeEntry.pathNodeKey(templateHeads[template[group] + 2 + field]);
  }

  /**
   * Go to the lane of a field, which the methods below read.
   *
   * @return its value class; {@link ValueClass#NONE} for a field that has no value, as null, an object or an array;
   *         {@link #MISSING} for one that the objects of the group do not have
   */
  public int lane(final int group, final int field) {
    final RowPage page = page();
    final int at = template[group] + 2 + field;
    if (templateRecords[at] == MISSING) {
      return valueClass = MISSING;
    }
    final long shape = page.shapeAt(shapes[group]);
    final long head = templateHeads[at];
    valueClass = ShapeEntry.valueClass(head);
    if (valueClass == ValueClass.NONE) {
      return valueClass;
    }
    final int value = (int) (page.word(shape) >>> 32) + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
    body = page.word(shape + Long.BYTES) >>> 32;
    reference = RowPage.reference(valueClass, value, (int) body, 0);
    texts = page.word(value);
    base = texts;
    where = page.word(value + (long) Long.BYTES);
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

  /** Exchange the rows that are in a bitmap and those that are not. */
  public void invert(final int group, final long[] bitmap) {
    final int count = rows[group];
    final int words = count + 63 >>> 6;
    for (int word = 0; word < words; word++) {
      bitmap[word] = ~bitmap[word];
    }
    if ((count & 63) != 0) {
      bitmap[words - 1] &= (1L << count) - 1;
    }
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

  /**
   * The decimal number that a text of a lane of class {@link ValueClass#NUMBER_BYTES} is.
   *
   * @param text from {@link #textOfCode} or {@link #textOfRow}
   * @param scale gets the digits behind the point, or {@link KeyValueLeafPage#DECIMAL_SCALE_UNAVAILABLE} for a number of
   *        another type, and for one whose digits or whose scale that method does not give
   * @return the number without its point
   */
  public long decimal(final long text, final int[] scale) {
    final RowPage page = page();
    if (!RowRecords.isNumberOfBytes(page.frame(), (int) text, (int) (text >>> 32))) {
      throw page.damage(RowRecords.NOT_ONE_NUMBER);
    }
    return KeyValueLeafPage.decimalAt(page.frame(), (int) text, scale);
  }

  /** The number that a text of a lane of class {@link ValueClass#NUMBER_BYTES} is, of any type; makes an object. */
  public Number numberOf(final long text) {
    return page().numberAt(text);
  }

  /** The number of a row, of any class of numbers; makes an object. */
  public Number numberValue(final int row) {
    return page().numberValue(reference | row);
  }

  /** The place of the text of a row in {@link #memory}, and in the high 32 bits its length. */
  public long textOfRow(final int row) {
    final RowPage page = page();
    return page.findText(reference | row);
  }

  /**
   * The places of all texts of a lane whose rows have texts of their own, as {@link #textOfRow} gives each of them, also
   * those of rows that are not live.
   */
  public void ownTexts(final int group, final long[] target) {
    final RowPage page = page();
    final int count = rows[group];
    final int startBack = (int) (texts >>> RowPage.OWN_START_BACK_SHIFT) & RowPage.SIX_BITS;
    final int startWidth = (int) (where >>> RowPage.OWN_START_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    final int frontBack = (int) (where >>> RowPage.OWN_FRONT_BACK_SHIFT) & RowPage.SIX_BITS;
    final int frontWidth = (int) (where >>> RowPage.OWN_FRONT_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    LaneKernels.decode(page.frame(), firstBit - startBack, stride, startWidth, count, target);
    LaneKernels.decode(page.frame(), firstBit, stride, width, count, codes);
    if (frontWidth != 0) {
      LaneKernels.decode(page.frame(), firstBit - frontBack, stride, frontWidth, count, fronts);
    } else {
      Arrays.fill(fronts, 0, count, 0);
    }
    final long place = body + (texts & RowPage.PLACE_MASK);
    final long bytes = texts >>> RowPage.OWN_BYTES_SHIFT & RowPage.PLACE_MASK;
    for (int row = 0; row < count; row++) {
      final long end = target[row] + codes[row];
      final long start = target[row] + fronts[row];
      if (start > end || end > bytes) {
        throw page.damage(RowPage.TEXT_LEAVES_ITS_ROW);
      }
      target[row] = place + start | end - start << 32;
    }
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
