/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;
import io.sirix.page.KeyValueLeafPage;

import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Objects;

/**
 * The column view of a page of rows (FMT-279): the values of a few fields as lanes. A scan keeps
 * one of these for each of its threads, says which fields it wants, and goes from page to page with
 * {@link #open}.
 *
 * <p>
 * The rows of a page that have one shape and one body are a <em>group</em>. A shape says once for
 * all of them which record has a field, so a page is asked shape by shape and not slot by slot, and
 * a page of which no shape has the first field is left after its shapes. Rows are numbered from 0
 * in each group, in the order of their slots. A field of a group is one lane: a number, a boolean
 * or a time of row <em>r</em> is {@code base + code(r) * divisor}, a text is in the dictionary of
 * its column at {@code code(r)} or among the texts of its row.
 *
 * <p>
 * Lanes answer only for rows of which everything that was asked for is live and in the row. The
 * records of the first field in all other rows are {@link #others}, to be read one by one. What the
 * page has beside its rows, slotted fragments and records that are nowhere but in an overflow page,
 * is not seen here.
 *
 * <p>
 * Nothing is allocated for a page once the arrays have the size of the largest one. Not safe for
 * use by several threads.
 */
public final class RowLanes {

  /** Of {@link #textsOfWholePage}: the page has to be opened. */
  public static final int NOT_KNOWN = -1;

  /** The field is in no row of the group: it is missing from their objects. */
  public static final int MISSING = -1;

  private static final int WORDS = RowRecords.SLOTS >>> 6;
  private static final int FIRST_TEMPLATES = 16;
  /** Room for a few shapes; the arrays grow with what is found. */
  private static final int FIRST_RECORDS = 64;
  private static final int FIRST_GROUPS = 16;
  private static final long UNKNOWN = Long.MIN_VALUE;
  /**
   * What a template says of a shape: that it does not have the first field, or has it but not as a
   * lane needs it.
   */
  private static final int NO_FIELD = -1;
  private static final int ONE_BY_ONE = -2;
  private static final int ON_ANOTHER_PATH = -3;
  /** What {@link #rangeOf} says of a set that is not one range. */
  static final long NO_TEXT = -1;
  static final long SEVERAL_RANGES = -2;

  private final int fields;
  private final int[] names;
  private final long[] paths;
  private final boolean ofOneObject;

  // What is known of the shapes of a table, by the first long of a shape: the span of records that
  // must be live, then the record of each field.
  private long[] entries = new long[0];
  /**
   * For the first long of a shape how many records it has, and in the high 32 bits where its template
   * is in {@link #templateRecords}, or {@link #NO_FIELD}.
   */
  private final Int2LongOpenHashMap templates = new Int2LongOpenHashMap(FIRST_TEMPLATES);
  private int[] templateRecords = new int[FIRST_RECORDS];
  /**
   * The first long of the entry of each field, so that a page does not have to read the shape table
   * again.
   */
  private long[] templateHeads = new long[FIRST_RECORDS];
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
  private long[] liveRows = LongArrays.EMPTY_ARRAY;
  private int[] groupOfShape = new int[FIRST_GROUPS];
  private int[] recordsOfShape = new int[FIRST_GROUPS];
  // These three get their room from who needs them first: many queries never do, and each of their threads has a view.
  private long[] runs = LongArrays.EMPTY_ARRAY;
  private int[] others = IntArrays.EMPTY_ARRAY;
  private int otherCount;
  private boolean hasName;
  /** Whether the page has one body, all of whose rows are live and have their fields in lanes. */
  private boolean allLive;
  private long @Nullable [] hidden;
  /** For {@link #textsOfPage} the texts of a dictionary that rows have. */
  private final long[] textsInUse = new long[WORDS];

  // The lane that was asked for last.
  private long base;
  private long divisor;
  private long firstBit;
  private int stride;
  private int width;
  private int valueClass;
  private long texts;
  private long where;
  /** Whether the lane is of a packed column (FMT-278). */
  private boolean packed;
  // Of its texts when each row has its own: where that of row 0 is, how far it is to the next, and whether the last byte
  // of each says how long it is.
  private long firstText;
  private int distance;
  private boolean withLengths;
  // Of its decimal numbers.
  private int largestScale;
  private int scaleBits;
  private long reference;

  private long[] codes = LongArrays.EMPTY_ARRAY;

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
   * A view for several fields of one object, which are taken from the lanes only when the row has the
   * object and all of its fields, all of them are live, and no other field than the first is an
   * array.
   *
   * @param nameKeys the name keys; the first field is the one whose records are counted, the others
   *        may be missing from an object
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
    this.templates.defaultReturnValue(UNKNOWN);
  }

  /**
   * Go to a page.
   *
   * @return how many groups have the first field
   */
  public int open(final RowPage next) {
    return open(next, null);
  }

  /**
   * Go to a page that is one fragment of several.
   *
   * @param hiddenSlots a bit for each slot that a newer fragment has, whose records are as good as gone here; {@code null} for none
   * @return how many groups have the first field
   */
  public int open(final RowPage next, final long @Nullable [] hiddenSlots) {
    opened = next;
    hidden = hiddenSlots;
    otherCount = 0;
    useTableOf(next);
    final int usedShapes = next.usedShapes();
    growTo(usedShapes);
    // This loop is most of the work on pages of wide records, where nearly every row has a shape of its own.
    final int[] groupOf = groupOfShape;
    final int[] recordsOf = recordsOfShape;
    int found = 0;
    int covered = 0;
    boolean elsewhere = false;
    boolean oneByOne = false;
    final MemorySegment frame = next.frame();
    for (int shape = 0; shape < usedShapes; shape++) {
      final long known = templateOf(next, shape, (int) RowPage.load(frame, next.shapeAt(shape)));
      final int at = (int) (known >> 32);
      recordsOf[shape] = (int) known;
      covered += (int) known;
      if (at < 0) {
        groupOf[shape] = NO_FIELD;
        elsewhere |= at == ON_ANOTHER_PATH;
      } else {
        groupOf[shape] = found;
        shapes[found] = shape;
        template[found++] = at;
        oneByOne |= templateRecords[at] == ONE_BY_ONE;
      }
    }
    groups = found;
    hasName = elsewhere || found != 0;
    if (found != 0 && !next.hasValues()) {
      RowPageOpener.current().beginScan(next);
    }
    allLive = found != 0 && !oneByOne && takeAllRows(usedShapes, covered);
    if (found != 0 && !allLive) {
      findRows();
    }
    return found;
  }

  private void growTo(final int usedShapes) {
    if (usedShapes > shapes.length) {
      // All are as long as the first, so they grow together.
      groupOfShape = IntArrays.grow(groupOfShape, usedShapes, 0);
      recordsOfShape = IntArrays.grow(recordsOfShape, usedShapes, 0);
      shapes = IntArrays.grow(shapes, usedShapes, 0);
      template = IntArrays.grow(template, usedShapes, 0);
      rows = IntArrays.grow(rows, usedShapes, 0);
      live = IntArrays.grow(live, usedShapes, 0);
    }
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

  // ==================== WHAT IS KNOWN OF A SHAPE ====================

  private void useTableOf(final RowPage next) {
    if (entries != next.entries()) {
      // Another table can have other shapes at the same place, and one that has loaded shapes stands in a larger array.
      entries = next.entries();
      templates.clear();
      templatesWithField = 0;
    }
  }

  /** What {@link #templates} has for a shape, whose first long is the lower half of the word that the page has for it. */
  private long templateOf(final RowPage page, final int shape, final int firstLong) {
    final long known = templates.get(firstLong);
    return known != UNKNOWN
        ? known
        : newTemplateOf(page, shape, firstLong);
  }

  /** Apart from {@link #templateOf}, which is small enough so to become a part of the loops over the shapes of a page. */
  private long newTemplateOf(final RowPage page, final int shape, final int firstLong) {
    final int records = page.shapes().records(page.shapeNumber(shape));
    final long made = (long) makeTemplate(firstLong, records) << 32 | records;
    templates.put(firstLong, made);
    return made;
  }

  private int makeTemplate(final int firstLong, final int records) {
    int first = NO_FIELD;
    int without = NO_FIELD;
    boolean repeated = false;
    // A store of wide records has hundreds of shapes of a hundred records, and each query looks through all of them once.
    final long[] all = entries;
    final int name = names[0];
    final int end = firstLong + records * ShapeEntry.LONGS;
    for (int at = firstLong + ShapeEntry.NAME; at < end; at += ShapeEntry.LONGS) {
      if (ShapeEntry.nameKey(all[at]) != name) {
        continue;
      }
      final int recordIndex = (at - firstLong) / ShapeEntry.LONGS;
      if (isNamed(firstLong, recordIndex, 0)) {
        if (isOnPath(firstLong, recordIndex, 0)) {
          repeated |= first != NO_FIELD;
          first = recordIndex;
        } else {
          without = ON_ANOTHER_PATH;
        }
      }
    }
    if (first == NO_FIELD) {
      return without;
    }
    final int at = templatesWithField++ * templateInts;
    templateRecords = IntArrays.grow(templateRecords, at + templateInts);
    templateHeads = LongArrays.grow(templateHeads, at + templateInts);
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
      final int recordIndex = templateRecords[at + 2 + field];
      if (recordIndex != MISSING) {
        templateHeads[at + 2 + field] = entries[firstLong + recordIndex * ShapeEntry.LONGS];
      }
    }
    return at;
  }

  private boolean isField(final int firstLong, final int recordIndex, final int field) {
    return isNamed(firstLong, recordIndex, field) && isOnPath(firstLong, recordIndex, field);
  }

  private boolean isNamed(final int firstLong, final int recordIndex, final int field) {
    final int at = firstLong + recordIndex * ShapeEntry.LONGS;
    return ShapeEntry.nameKey(entries[at + ShapeEntry.NAME]) == names[field]
        && RowRecordKinds.has(ShapeEntry.kind(entries[at]), RowRecordKinds.NAME);
  }

  private boolean isOnPath(final int firstLong, final int recordIndex, final int field) {
    return paths[field] == -1
        || ShapeEntry.pathNodeKey(entries[firstLong + recordIndex * ShapeEntry.LONGS]) == paths[field];
  }

  private int valueClass(final int firstLong, final int recordIndex) {
    return ShapeEntry.valueClass(entries[firstLong + recordIndex * ShapeEntry.LONGS]);
  }

  /**
   * Follow the children of the object that has the first field. It is one for the lanes when all of
   * them are records of the shape, one behind the other, and no name of a field that is wanted comes
   * twice. Nor may one be an array: what a comparison with an array says depends on its elements.
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private boolean findObject(final int firstLong, final int records, final int first, final int at) {
    Arrays.fill(templateRecords, at + 3, at + 2 + fields, MISSING);
    final int parent = ShapeEntry.parent(entries[firstLong + first * ShapeEntry.LONGS + ShapeEntry.NAME]);
    // What says that the parent is somewhere else is a number far below 0.
    final int object = first + parent;
    if (object < 0 || object >= first) {
      return false;
    }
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
   * Take the number of rows of each group from the codes of the shapes, which stand behind the header
   * of the body: one cache line for most pages, where the runs of a page of a few large rows are in
   * as many lines as it has blocks.
   *
   * @return false if a row of the page is not live, or the shapes have not the numbers of one body
   */
  private boolean takeAllRows(final int usedShapes, final int recordsOfShapes) {
    final RowPage page = page();
    if (!page.hasShapesAsInBody() || hidden != null) {
      return false; // the codes of the body would count for other shapes
    }
    final long bodyAt = page.word(page.shapeAt(0) + (long) Long.BYTES) >>> 32;
    final long header = page.word(bodyAt);
    if (((int) (header >>> RowPageLayout.SHAPES_SHIFT) & RowPageLayout.TEN_BITS) + 1 != usedShapes) {
      return false; // all rows of a shape are gone
    }
    final int all = ((int) (header >>> RowPageLayout.ROWS_SHIFT) & RowPageLayout.TEN_BITS) + 1;
    if (usedShapes == 1 || usedShapes == all) {
      // Every shape has the same number of rows, one or all, and nobody has to read the codes.
      final int each = all / usedShapes;
      if (page.coveredSlots() != each * recordsOfShapes) {
        return false;
      }
      for (int group = 0; group < groups; group++) {
        rows[group] = each;
        live[group] = each;
      }
      page.foundWhole();
      return true;
    }
    Arrays.fill(rows, 0, groups, 0);
    if (page.coveredSlots() != countRows(page, bodyAt, usedShapes, all)) {
      return false;
    }
    System.arraycopy(rows, 0, live, 0, groups);
    page.foundWhole();
    return true;
  }

  /**
   * Count the rows of each group by the codes of the shapes.
   *
   * @return how many records all rows have
   */
  private int countRows(final RowPage page, final long bodyAt, final int usedShapes, final int all) {
    final int codeWidth = Integer.SIZE - Integer.numberOfLeadingZeros(usedShapes - 1);
    final long codesAt = bodyAt + RowPageLayout.HEADER_BYTES + (long) usedShapes * RowPageLayout.SHAPE_NUMBER_BYTES;
    int covered = 0;
    if (all * codeWidth <= Long.SIZE) {
      // The codes of a page with few rows are in one word, which is read once.
      long word = page.word(codesAt);
      final int mask = (1 << codeWidth) - 1;
      for (int row = 0; row < all; row++, word >>>= codeWidth) {
        covered += countRow((int) word & mask);
      }
      return covered;
    }
    runs = LongArrays.grow(runs, all, 0);
    LaneKernels.decode(page.frame(), codesAt << 3, codeWidth, codeWidth, all, runs);
    for (int row = 0; row < all; row++) {
      covered += countRow((int) runs[row]);
    }
    return covered;
  }

  private int countRow(final int shape) {
    final int group = groupOfShape[shape];
    if (group != NO_FIELD) {
      rows[group]++;
    }
    return recordsOfShape[shape];
  }

  private void findRows() {
    final RowPage page = page();
    Arrays.fill(rows, 0, groups, 0);
    Arrays.fill(live, 0, groups, 0);
    liveRows = LongArrays.grow(liveRows, groups * WORDS, 0);
    Arrays.fill(liveRows, 0, groups * WORDS, 0);
    final int count = takeRuns(page);
    for (int i = 0; i < count; i++) {
      final long run = runs[i];
      final int group = groupOfShape[RowPage.shape(run)];
      if (group != NO_FIELD) {
        addRun(run, group, RowPage.first(run), RowPage.last(run));
      }
    }
  }

  /** Copy the runs of a page to the front of {@link #runs}. */
  private int takeRuns(final RowPage page) {
    // There can be more than the page has rows: fragments cut each other's rows in pieces, and a removed marker repeats.
    runs = LongArrays.grow(runs, RowRecords.SLOTS, 0);
    return page.copyRuns(runs);
  }

  private void addOther(final int slot) {
    others = IntArrays.grow(others, otherCount + 1, otherCount);
    others[otherCount++] = slot;
  }

  private void addRun(final long run, final int group, final int from, final int last) {
    final int at = template[group];
    final int rowSlot = RowPage.rowSlot(run);
    final int first = templateRecords[at];
    if (first == ONE_BY_ONE) {
      addOthers(run, from, last);
      return;
    }
    if (from <= rowSlot + first && last >= rowSlot + templateRecords[at + 1]
        && !isAnyHidden(rowSlot + first, rowSlot + templateRecords[at + 1])) {
      final int rank = RowPage.rank(run);
      liveRows[group * WORDS + (rank >>> 6)] |= 1L << rank;
      live[group]++;
      rows[group] = Math.max(rows[group], rank + 1);
    } else {
      final int slot = rowSlot + templateRecords[at + 2];
      if (from <= slot && slot <= last && !isAnyHidden(slot, slot)) {
        addOther(slot);
      }
    }
  }

  private boolean isAnyHidden(final int from, final int last) {
    final long[] slots = hidden;
    if (slots != null) {
      for (int slot = from; slot <= last; slot++) {
        if ((slots[slot >>> 6] >>> slot & 1) != 0) {
          return true;
        }
      }
    }
    return false;
  }

  /** The records of the first field in a run whose shape has it more than once, or not in a lane. */
  private void addOthers(final long run, final int from, final int last) {
    final RowPage page = page();
    final int firstLong = (int) page.word(page.shapeAt(RowPage.shape(run)));
    final int rowSlot = RowPage.rowSlot(run);
    for (int slot = from; slot <= last; slot++) {
      if (isField(firstLong, slot - rowSlot, 0) && !isAnyHidden(slot, slot)) {
        addOther(slot);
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
   * The slots of a field, for who needs to know which record a value belongs to. Walks the rows of
   * the page once.
   *
   * @param target gets a slot for each row of the group, or -1 for one that is not live
   */
  public void slots(final int group, final int field, final int[] target) {
    final RowPage page = page();
    final int recordIndex = templateRecords[template[group] + 2 + field];
    final int firstRecord = templateRecords[template[group]];
    final int lastRecord = templateRecords[template[group] + 1];
    Arrays.fill(target, 0, rows[group], -1);
    if (recordIndex == MISSING) {
      return;
    }
    final int count = takeRuns(page);
    for (int i = 0; i < count; i++) {
      final long run = runs[i];
      final int rowSlot = RowPage.rowSlot(run);
      if (RowPage.shape(run) == shapes[group] && RowPage.first(run) <= rowSlot + firstRecord
          && RowPage.last(run) >= rowSlot + lastRecord && !isAnyHidden(rowSlot + firstRecord, rowSlot + lastRecord)) {
        target[RowPage.rank(run)] = rowSlot + recordIndex;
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
   * @return its value class; {@link ValueClass#NONE} for a field that has no value, as null, an
   *         object or an array; {@link #MISSING} for one that the objects of the group do not have
   */
  public int lane(final int group, final int field) {
    final RowPage page = page();
    final int at = template[group] + 2 + field;
    if (templateRecords[at] == MISSING) {
      valueClass = MISSING;
      return MISSING;
    }
    final long shape = page.shapeAt(shapes[group]);
    final long head = templateHeads[at];
    valueClass = ShapeEntry.valueClass(head);
    if (valueClass == ValueClass.NONE) {
      return ValueClass.NONE;
    }
    if (!page.hasValues()) {
      RowPageOpener.current().writeValue(page, shapes[group], ShapeEntry.valueIndex(head));
    }
    final int value = (int) (page.word(shape) >>> 32) + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
    body = page.word(shape + Long.BYTES) >>> 32;
    reference = RowPage.reference(valueClass, value, (int) body, 0);
    texts = page.word(value);
    base = texts;
    where = page.word(value + (long) Long.BYTES);
    packed = where < 0 && ValueClass.isBytes(valueClass);
    if (packed) {
      openPacked(page);
    }
    firstBit = (body << 3) + (where & RowPage.BIT_MASK);
    stride = (int) (where >>> RowPage.VALUE_STRIDE_SHIFT) & RowPage.SEVEN_BITS;
    width = (int) (where >>> RowPage.VALUE_WIDTH_SHIFT) & RowPage.SEVEN_BITS;
    divisor = Math.max(1, where >>> RowPage.VALUE_DIVISOR_SHIFT);
    return valueClass;
  }

  /**
   * A packed column has its texts behind the body, or has decimal numbers and no bytes at all. In both forms the words of
   * the values name them as in a plain column: by their place in the dictionary, or they are the number.
   */
  private void openPacked(final RowPage page) {
    if (valueClass == ValueClass.NUMBER_BYTES) {
      base = PackedTexts.base(page.frame(), body, texts, where);
      largestScale = PackedTexts.largestScale(texts, where);
      scaleBits = PackedTexts.scaleBits(texts, where);
    } else if (PackedTexts.isOfRows(where)) {
      firstText = PackedTexts.placeOfRow0(where) + body;
      distance = PackedTexts.distanceOfRows(where);
      withLengths = PackedTexts.haveRowsLengths(where);
      where = PackedTexts.fieldOfRows(texts);
      texts = 0; // no dictionary, whatever its bits are
    }
  }

  /**
   * The numbers of the lane, with those of rows that are not live: of integers, booleans and times as
   * they are, of class {@link ValueClass#DOUBLE} as bits.
   *
   * @param target gets a number for each row of the group
   */
  public void numbers(final int group, final long[] target) {
    final RowPage page = page();
    final int count = rows[group];
    if (isAnyCodeANumber(valueClass, base, divisor, width)) {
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

  /**
   * Whether {@link RowPage#number} refuses no code of a lane, so that nobody has to look at each. For
   * times with milliseconds the answer is always false, as not every number between two of them is
   * one.
   */
  static boolean isAnyCodeANumber(final int valueClass, final long base, final long divisor, final int width) {
    final long most = LaneKernels.mask(width);
    if (divisor != 1 && Long.compareUnsigned(most, Long.MAX_VALUE / divisor) > 0) {
      return false;
    }
    return switch (valueClass) {
      case ValueClass.LONG, ValueClass.DOUBLE -> true;
      case ValueClass.INTEGER -> isIn(Integer.MIN_VALUE, Integer.MAX_VALUE, base, most * divisor);
      case ValueClass.BOOLEAN -> isIn(0, 1, base, most * divisor);
      case ValueClass.DATE, ValueClass.TIME_T, ValueClass.TIME_SPACE, ValueClass.TIME_Z ->
        most >= 0 && TimestampText.isTime(base, valueClass) && TimestampText.isTime(base + most * divisor, valueClass);
      default -> false;
    };
  }

  /** Whether a base, and the base and an unsigned number more, lie between two numbers. */
  private static boolean isIn(final long smallest, final long largest, final long base, final long more) {
    return smallest <= base && base <= largest && Long.compareUnsigned(more, largest - base) <= 0;
  }

  /**
   * Which rows have a number in a range, for a lane of integers, booleans or times. The bounds become
   * codes once; if no code of this width lies in between, or all do, no value is read.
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
    final long last = Long.compareUnsigned(high, largest) < 0
        ? high
        : largest;
    if (Long.compareUnsigned(low, last) > 0) {
      clear(group, target);
    } else if (low == 0 && last == largest) {
      fill(group, target);
    } else {
      LaneKernels.select(page.frame(), firstBit, stride, width, rows[group], low, last, target);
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
   * How many texts the dictionary of the lane has, or 0 when each row has its own. For a lane of
   * class {@link ValueClass#TEXT}, or of {@link ValueClass#NUMBER_BYTES}, whose texts are a tag and
   * the bytes of a number.
   */
  public int different() {
    if (packed) {
      return !PackedTexts.isInDictionary(where)
          ? 0
          : valueClass == ValueClass.TEXT
              ? PackedTexts.differentTexts(texts)
              : PackedTexts.differentNumbers(texts);
    }
    return (texts & RowPage.TEXT_DICTIONARY) != 0
        ? (int) (texts >>> RowPage.DIFFERENT_SHIFT) & RowPage.TEN_BITS
        : 0;
  }

  /**
   * Where the dictionary of the lane starts in {@link #memory}: the same for two lanes that share
   * one, and never 0.
   */
  public long dictionary() {
    return packed
        ? PackedTexts.placeOfDictionary(texts, valueClass) + body
        : body + (texts & RowPage.PLACE_MASK);
  }

  /** The memory of the texts. */
  public MemorySegment memory() {
    final RowPage page = page();
    return page.frame();
  }

  /**
   * The place of a text of the dictionary in {@link #memory}, and in the high 32 bits its length. Of a lane of class
   * {@link ValueClass#NUMBER_BYTES} it is only for {@link #decimal} and {@link #numberOf}: a page can have such numbers
   * without their bytes.
   */
  public long textOfCode(final int code) {
    final RowPage page = page();
    if (packed) {
      return valueClass == ValueClass.TEXT
          ? PackedTexts.findPlace(page.frame(), body, texts, code)
          : PackedTexts.rawOfPlace(page.frame(), body, texts, code);
    }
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
   * @param scale gets the digits behind the point, or
   *        {@link KeyValueLeafPage#DECIMAL_SCALE_UNAVAILABLE} for a number of another type, and for
   *        one whose digits or whose scale that method does not give
   * @return the number without its point
   */
  public long decimal(final long text, final int[] scale) {
    final RowPage page = page();
    if (packed) {
      return PackedTexts.decimal(text, base, largestScale, scaleBits, scale, page.pageKey());
    }
    if (!RowRecords.isNumberOfBytes(page.frame(), (int) text, (int) (text >>> 32))) {
      throw page.damage(RowRecords.NOT_ONE_NUMBER);
    }
    return KeyValueLeafPage.decimalAt(page.frame(), (int) text, scale);
  }

  /**
   * The number that a text of a lane of class {@link ValueClass#NUMBER_BYTES} is, of any type; makes
   * an object.
   */
  public Number numberOf(final long text) {
    final RowPage page = page();
    return packed
        ? PackedTexts.decimalNumber(text, base, largestScale, scaleBits, page.pageKey())
        : page.numberAt(text);
  }

  /** The number of a row, of any class of numbers; makes an object. */
  public Number numberValue(final int row) {
    return page().numberValue(reference | row);
  }

  /** The text of a row, as {@link #textOfCode} gives one of a dictionary. */
  public long textOfRow(final int row) {
    final RowPage page = page();
    return packed && valueClass == ValueClass.NUMBER_BYTES
        ? PackedTexts.raw(page.frame(), body, texts, where, row, page.pageKey())
        : page.findText(reference | row);
  }

  /**
   * The places of all texts of a lane whose rows have texts of their own, as {@link #textOfRow} gives
   * each of them, also those of rows that are not live.
   */
  public void ownTexts(final int group, final long[] target) {
    final MemorySegment frame = page().frame();
    if (packed && valueClass == ValueClass.NUMBER_BYTES) {
      LaneKernels.decode(frame, firstBit, stride, width, rows[group], target);
    } else {
      addTextsOfRows(frame, rows[group], target, 0);
    }
  }

  /** Put the texts of the rows of a lane without a dictionary into an array from an index on, and return the index behind them. */
  private int addTextsOfRows(final MemorySegment frame, final int count, final long[] target, final int from) {
    return packed
        ? addPackedTexts(frame, count, target, from)
        : addOwnTexts(frame, count, target, from);
  }

  private int addOwnTexts(final MemorySegment frame, final int count, final long[] target, final int from) {
    final int startBack = (int) (texts >>> RowPage.OWN_START_BACK_SHIFT) & RowPage.SIX_BITS;
    final int startWidth = (int) (where >>> RowPage.OWN_START_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    final int frontBack = (int) (where >>> RowPage.OWN_FRONT_BACK_SHIFT) & RowPage.SIX_BITS;
    final int frontWidth = (int) (where >>> RowPage.OWN_FRONT_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    final long starts = LaneKernels.mask(startWidth);
    final long fronts = LaneKernels.mask(frontWidth);
    final long ends = LaneKernels.mask(width);
    final int frontAt = startBack - frontBack;
    final long place = body + (texts & RowPage.PLACE_MASK);
    final long bytes = texts >>> RowPage.OWN_BYTES_SHIFT & RowPage.PLACE_MASK;
    long bit = firstBit - startBack;
    for (int row = 0; row < count; row++, bit += stride) {
      // The start and the two ends are in one word of at most 56 bits (FMT-264), so one load has them
      // all.
      RowFormDiagnostics.pageLongs(1);
      final long word = frame.get(LE.LONG, bit >>> 3) >>> (bit & 7);
      final long first = word & starts;
      final long end = first + (word >>> startBack & ends);
      final long start = first + (word >>> frontAt & fronts);
      if (start > end || end > bytes) {
        throw page().damage(RowPage.TEXT_LEAVES_ITS_ROW);
      }
      target[from + row] = place + start | end - start << 32;
    }
    return from + count;
  }

  /**
   * The texts of the first field in one pass over the groups, for who wants to know which texts there are: every text that a
   * row of a taken group has is among them, and no other. Pages of wide records have a shape for nearly every row, so what
   * is done once for a group is done once for a text.
   *
   * @param target gets the places and lengths, as {@link #textOfRow} gives them; it has room for {@link RowRecords#SLOTS}
   * @param taken gets a bit for each group whose rows are covered. The others have no texts, or the page has rows that are not
   *        live
   * @return how many texts there are
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  public int textsOfPage(final long[] target, final long[] taken) {
    final RowPage page = page();
    if (!allLive || !page.hasValues()) {
      return 0;
    }
    if (paths[0] > 0) {
      final int count = dictionaryOfPath(page, target, taken);
      if (count != 0) {
        return count;
      }
    }
    final MemorySegment frame = page.frame();
    long dictionary = 0;
    long bodyOfDictionary = 0;
    long whereOfDictionary = 0;
    int count = 0;
    for (int group = 0; group < groups; group++) {
      final long head = templateHeads[template[group] + 2];
      if (ShapeEntry.valueClass(head) != ValueClass.TEXT) {
        continue;
      }
      final long shape = page.shapeAt(shapes[group]);
      final long value = (page.word(shape) >>> 32) + (long) ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
      final long lane = page.word(value);
      body = page.word(shape + Long.BYTES) >>> 32;
      where = page.word(value + Long.BYTES);
      texts = lane;
      valueClass = ValueClass.TEXT;
      packed = where < 0;
      if (packed) {
        openPacked(page);
      }
      firstBit = (body << 3) + (where & RowPage.BIT_MASK);
      stride = (int) (where >>> RowPage.VALUE_STRIDE_SHIFT) & RowPage.SEVEN_BITS;
      width = (int) (where >>> RowPage.VALUE_WIDTH_SHIFT) & RowPage.SEVEN_BITS;
      if (different() == 0) {
        count = addTextsOfRows(frame, rows[group], target, count);
      } else {
        if (lane != dictionary || body != bodyOfDictionary) {
          final long bodyOfLane = body;
          final long whereOfLane = where;
          if (dictionary != 0) {
            toDictionary(bodyOfDictionary, dictionary, whereOfDictionary);
            count = addTextsInUse(target, count);
          }
          dictionary = lane;
          bodyOfDictionary = bodyOfLane;
          whereOfDictionary = whereOfLane;
          toDictionary(bodyOfLane, lane, whereOfLane);
        }
        useTexts(frame, rows[group]);
      }
      taken[group >>> 6] |= 1L << group;
    }
    if (dictionary == 0) {
      return count;
    }
    toDictionary(bodyOfDictionary, dictionary, whereOfDictionary);
    return addTextsInUse(target, count);
  }

  /** Set what {@link #different} and {@link #textOfCode} read of a lane of texts with a dictionary. */
  private void toDictionary(final long bodyOfLane, final long textsOfLane, final long whereOfLane) {
    body = bodyOfLane;
    texts = textsOfLane;
    where = whereOfLane;
    packed = whereOfLane < 0;
  }

  /**
   * The texts of a path are one column of the page (FMT-262), and a path has one name. When the column has a dictionary, all
   * texts of the field are in it and each one has a row, so no row is read.
   *
   * @return how many there are; 0 for a page whose rows have texts of their own, or without a text of the path
   */
  private int dictionaryOfPath(final RowPage page, final long[] target, final long[] taken) {
    boolean found = false;
    for (int group = 0; group < groups; group++) {
      final long head = templateHeads[template[group] + 2];
      if (ShapeEntry.valueClass(head) != ValueClass.TEXT) {
        continue;
      }
      if (!found) {
        found = true;
        toTexts(page, shapes[group], head);
        if (different() == 0) {
          return 0;
        }
      }
      taken[group >>> 6] |= 1L << group;
    }
    return found
        ? textsOfDictionary(page, target)
        : 0;
  }

  /**
   * What {@link #open} and {@link #textsOfPage} find on a page that is one body with all rows live, if some scan has found that out. They
   * would look for the groups and count their rows, and no answer depends on them. The view is at no page after an answer below 0, and
   * has no group after another.
   *
   * @param next a page of which nothing is beside its rows
   * @param target gets each text of the field once; it has room for {@link RowRecords#SLOTS}
   * @return how many texts there are; {@link #NOT_KNOWN} if the page has to be opened, because the field has other values or no dictionary, or nobody knows that
   *         the rows are live
   */
  public int textsOfWholePage(final RowPage next, final long[] target) {
    opened = null;
    groups = 0;
    otherCount = 0;
    if (!next.isWhole() || !next.hasValues() || fields != 1 || paths[0] <= 0) {
      return NOT_KNOWN;
    }
    useTableOf(next);
    final int usedShapes = next.usedShapes();
    boolean found = false;
    final MemorySegment frame = next.frame();
    for (int shape = 0; shape < usedShapes; shape++) {
      final int at = (int) (templateOf(next, shape, (int) RowPage.load(frame, next.shapeAt(shape))) >> 32);
      if (at < 0) {
        continue;
      }
      final long head = templateHeads[at + 2];
      if (templateRecords[at] == ONE_BY_ONE || ShapeEntry.valueClass(head) != ValueClass.TEXT) {
        return NOT_KNOWN;
      }
      if (!found) {
        found = true;
        toTexts(next, shape, head);
        if (different() == 0) {
          return NOT_KNOWN;
        }
      }
    }
    opened = next;
    return found
        ? textsOfDictionary(next, target)
        : 0;
  }

  /** Go to the texts of a shape without its rows. */
  private void toTexts(final RowPage page, final int shape, final long head) {
    final long at = page.shapeAt(shape);
    final long value = (page.word(at) >>> 32) + (long) ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
    valueClass = ValueClass.TEXT;
    toDictionary(page.word(at + Long.BYTES) >>> 32, page.word(value), page.word(value + Long.BYTES));
  }

  private int textsOfDictionary(final RowPage page, final long[] target) {
    final int different = different();
    if (packed) {
      for (int code = 0; code < different; code++) {
        target[code] = textOfCode(code);
      }
      return different;
    }
    // One text ends where the next one starts, so each offset is read once.
    final int offsetWidth = (int) (texts >>> RowPage.OFFSET_WIDTH_SHIFT) & RowPage.FIVE_BITS;
    final long mask = LaneKernels.mask(offsetWidth);
    final long textsAt = body + (texts >>> RowPage.TEXTS_SHIFT & RowPage.PLACE_MASK);
    long offset = body + (texts & RowPage.PLACE_MASK) << 3;
    long start = page.word(offset >>> 3) >>> (offset & 7) & mask;
    for (int code = 0; code < different; code++) {
      offset += offsetWidth;
      final long end = page.word(offset >>> 3) >>> (offset & 7) & mask;
      target[code] = textsAt + start | end - start << 32;
      start = end;
    }
    return different;
  }

  /** Mark the texts of the dictionary of the lane that its rows have. Fields of several names can share one (FMT-262). */
  private void useTexts(final MemorySegment frame, final int count) {
    final int different = different();
    final long mask = LaneKernels.mask(width);
    long bit = firstBit;
    for (int row = 0; row < count; row++, bit += stride) {
      RowFormDiagnostics.pageLongs(1);
      final int code = (int) (frame.get(LE.LONG, bit >>> 3) >>> (bit & 7) & mask);
      if (code >= different) {
        Arrays.fill(textsInUse, 0);
        throw page().damage("a value names text " + code + " of " + different);
      }
      textsInUse[code >>> 6] |= 1L << code;
    }
  }

  /** Add the marked texts of the dictionary to an array from an index on, take the marks away, and return the index behind them. */
  private int addTextsInUse(final long[] target, final int from) {
    int count = from;
    for (int word = 0; word < different() + 63 >>> 6; word++) {
      for (long rest = textsInUse[word]; rest != 0; rest &= rest - 1) {
        target[count++] = textOfCode((word << 6) + Long.numberOfTrailingZeros(rest));
      }
      textsInUse[word] = 0;
    }
    return count;
  }

  private int addPackedTexts(final MemorySegment frame, final int count, final long[] target, final int from) {
    final int step = distance;
    long at = firstText;
    if (withLengths) {
      for (int row = 0; row < count; row++, at += step) {
        target[from + row] = at | (long) frame.get(ValueLayout.JAVA_BYTE, at + step - 1) << 32;
      }
    } else {
      for (int row = 0; row < count; row++, at += step) {
        target[from + row] = at | (long) step << 32;
      }
    }
    return from + count;
  }

  /** Write the text of a row of any class of texts and times; as {@link RowPage#copyText}. */
  public int copyText(final int row, final byte[] target) {
    final RowPage page = page();
    return page.copyText(reference | row, target);
  }

  /**
   * The texts of a set as one range, which the kernel compares in one pass over the lane.
   *
   * @param set a bit for each text
   * @param count how many texts there are
   * @return the first of the set, with the last in the high 32 bits, or {@link #NO_TEXT}, or
   *         {@link #SEVERAL_RANGES}
   */
  static long rangeOf(final long[] set, final int count) {
    final int words = count + 63 >>> 6;
    int from = 0;
    while (from < words && set[from] == 0) {
      from++;
    }
    if (from == words) {
      return NO_TEXT;
    }
    int to = words - 1;
    while (set[to] == 0) {
      to--;
    }
    final int first = (from << 6) + Long.numberOfTrailingZeros(set[from]);
    final int last = (to << 6) + 63 - Long.numberOfLeadingZeros(set[to]);
    int size = 0;
    for (int word = from; word <= to; word++) {
      size += Long.bitCount(set[word]);
    }
    return last - first == size - 1
        ? first | (long) last << 32
        : SEVERAL_RANGES;
  }

  /**
   * Which rows have a text of a set, for a lane with a dictionary.
   *
   * @param set a bit for each text of the dictionary
   * @param target gets a bit for each row of the group, also for those that are not live
   */
  public void selectTexts(final int group, final long[] set, final long[] target) {
    final long range = rangeOf(set, different());
    if (range == NO_TEXT) {
      clear(group, target);
      return;
    }
    if (range != SEVERAL_RANGES) {
      selectCodes(group, range & 0xFFFF_FFFFL, range >>> 32, target);
      return;
    }
    final int all = rows[group];
    codes = LongArrays.grow(codes, all, 0);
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
