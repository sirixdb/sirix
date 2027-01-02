/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.exception.SirixIOException;
import io.sirix.node.LE;
import io.sirix.page.FormatReservations;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

import static io.sirix.page.row.RowPageLayout.GAP_LANE_BITS;
import static io.sirix.page.row.RowPageLayout.GAP_LIST_BITS;
import static io.sirix.page.row.RowPageLayout.GROUP_BITS;
import static io.sirix.page.row.RowPageLayout.LANES;
import static io.sirix.page.row.RowPageLayout.LINK_LANES;
import static io.sirix.page.row.RowPageLayout.MAX_ROWS;
import static io.sirix.page.row.RowPageLayout.MAX_SHAPES;
import static io.sirix.page.row.RowPageLayout.bits;

/**
 * Where everything is in the body of a row page (FMT-262, FMT-264). {@link #open} checks every rule of
 * FMT-268 that holds for a page as a whole, so that nothing behind it reads outside the body; what
 * belongs to a single value is checked when the value is read. The arrays are reused from page to
 * page.
 */
final class RowPageDirectory {

  // What a message about a damaged body names.
  private static final String REVISION_LANES = "revision lanes";
  private static final String COLUMNS = "columns";
  private static final String LIST_DOES_NOT_FIT = "its list of values does not fit its shapes";
  private static final String UNKNOWN_TEXT_COLUMN = "a text column has an unknown form";
  private static final String DICTIONARIES = "dictionaries";
  private static final String LETTERS = "letters";
  private static final String LABELS = "labels";
  private static final String PREFIXES_DO_NOT_FIT = "the prefixes of its labels do not fit their offsets";
  private static final String BAD_LABEL = "a label has a division that no row page has";
  /** The slot, the length and the label of a record without a row. */
  private static final int LEAST_BYTES_BESIDE = 2 * Short.BYTES + 1;
  private static final String NO_LABEL_FOLLOWS = "no label follows for a record of a row";

  /** No code of a lane has a meaning of its own. */
  private static final int NO_CODE = -1;
  private static final int NO_PLACE = -1;
  static final int ALL_PLACES = -1;

  // What is known of each column of an open page: its width, two marks, and where its descriptor is.
  private static final int WORD_WIDTH = 0xFF;
  private static final int WORD_OWN_TEXTS = 1 << 8;
  private static final int WORD_IN_USE = 1 << 9;
  private static final int WORD_DESCRIPTOR_SHIFT = 10;
  /** A text start, a text end and an offset of a dictionary have at most this many bits. */
  private static final int MAX_POSITION_BITS = Integer.SIZE - 1;
  private static final int REVISION_BITS = Integer.SIZE;

  long firstKey;
  private long pageKey;
  /** The memory of the body, which starts at {@link #bodyAt}. */
  private MemorySegment memory = MemorySegment.NULL;
  private long bodyAt;
  private int end;
  private int at;
  private int flags;

  // The shapes of the page.
  int shapes;
  long[] entries = new long[0];
  final int[] shapeNumber = new int[MAX_SHAPES];
  final int[] firstLongOfShape = new int[MAX_SHAPES];
  final int[] recordsOfShape = new int[MAX_SHAPES];
  private final int[] rowsOfShape = new int[MAX_SHAPES];
  private final long[] hashesOfShape = new long[MAX_SHAPES];
  // The labels, if the page has any.
  private int labelStep;
  /** The labels of records without a row; {@code null} for a page that has none. The page keeps the object. */
  private @Nullable LabelsBesideRows labelsBeside;
  private int prefixBits;
  private int labelBits;
  private long baseOfLabels;
  private long divisorOfLabels;
  private int labelsAt;
  private int prefixOffsetsAt;
  private int prefixOffsetWidth;
  private int prefixesAt;
  /** For each record of each shape what {@link RowLabels} says, and where those of a shape start. */
  final int[] steps = new int[RowRecords.SLOTS];
  final int[] firstStep = new int[MAX_SHAPES + 1];
  private final int[] siblingsOfRoot = new int[MAX_SHAPES];
  private final int[] counts = new int[RowRecords.SLOTS];
  private final int[] prefixTable = new int[2 * MAX_ROWS];
  private final int[] firstValueOfShape = new int[MAX_SHAPES];
  private final int[] valuesOfShape = new int[MAX_SHAPES];
  private int[] fieldsOfValues = new int[0];
  private int fields;
  private final int[] listedOfShape = new int[MAX_SHAPES];
  private boolean anyListed;
  private final int[] sorted = new int[MAX_SHAPES];

  int rows;
  final int[] shapeOfRow = new int[MAX_ROWS];
  final int[] rankOfRow = new int[MAX_ROWS];
  final int[] slotOfRow = new int[MAX_ROWS];

  // The five lanes. A code is what stands in the row word, less the marks for no link and an outlier.
  private final int[] laneWidth = new int[LANES];
  private final long[] laneBit = new long[LANES];
  private final int[] laneStride = new int[LANES];
  private final long[] laneBase = new long[LANES];
  private final int[] nullCode = new int[LINK_LANES];
  private final int[] outlierCode = new int[LINK_LANES];
  private final boolean[] relative = new boolean[LINK_LANES];
  private final int[] outliers = new int[LINK_LANES];
  private final int[] outliersAt = new int[LINK_LANES];
  private final int[] outlierSize = new int[LINK_LANES];
  /** Where the revisions of a dictionary start, 0 without one. */
  private final int[] revisionsAt = new int[LANES];
  private final int[] revisionSize = new int[LANES];
  private final int[] revisions = new int[LANES];

  int listed;
  private int listedAt;
  private int listedSize;

  final RowColumns columns = new RowColumns();
  private final int[] wordOfColumn = new int[RowRecords.SLOTS];
  // Of the number columns, for whoever called readNumbers().
  private final long[] baseOfColumn = new long[RowRecords.SLOTS];
  private final long[] divisorOfColumn = new long[RowRecords.SLOTS];
  private final long[] largestCode = new long[RowRecords.SLOTS];
  // Of the columns with a dictionary.
  private final int[] offsetsAt = new int[RowRecords.SLOTS];
  private final int[] offsetWidth = new int[RowRecords.SLOTS];
  private final int[] different = new int[RowRecords.SLOTS];
  private final int[] textsAt = new int[RowRecords.SLOTS];

  /** Whether a text column is packed, and in which way; 0 for every other. */
  private final int[] packedAs = new int[RowRecords.SLOTS];
  /** For a packed column the bits of a number or a letter, which the word of the column does not say. */
  private final int[] packedWidth = new int[RowRecords.SLOTS];
  private final int[] baseSize = new int[RowRecords.SLOTS];
  private final int[] largestScale = new int[RowRecords.SLOTS];
  private final int[] scaleBits = new int[RowRecords.SLOTS];
  private final int[] headAt = new int[RowRecords.SLOTS];
  private final int[] bitsOfText = new int[RowRecords.SLOTS];
  /** So many bytes suffice for all values of the packed columns. */
  int bytesOfPacked;
  /** For a packed column of texts, where a page has them written out: the first one, from the body on. */
  private final int[] writtenAt = new int[RowRecords.SLOTS];
  private final int[] writtenDistance = new int[RowRecords.SLOTS];
  private final boolean[] dictionaryWritten = new boolean[RowRecords.SLOTS];
  private byte[] texts = new byte[0];

  /** Where the first group of each shape is. */
  private final int[] groupsAt = new int[MAX_SHAPES];
  private int groupEnd;
  private int groupWidth;

  // Where the values of a place are, of those that were asked for.
  private final long[] placeBit = new long[RowRecords.SLOTS];
  private final int[] placeStride = new int[RowRecords.SLOTS];
  /** For own texts the bit of the text start of the group. */
  private final long[] startBit = new long[RowRecords.SLOTS];
  /** For own texts the place of the one in front in the same group. */
  private final int[] ownInFront = new int[RowRecords.SLOTS];
  private int startWidth;
  private int ownAt;
  private int ownBytes;

  /** Where the text is that {@link #findText} looked for. */
  int textAt;
  int textLength;

  /**
   * Open a page. The memory has to stay as long as somebody asks for something of the page.
   *
   * @param source has the body from byte {@code from} on, and eight bytes behind it, whatever they are
   * @param length the bytes of the body
   * @throws SirixIOException if the body breaks a rule
   */
  void open(final MemorySegment source, final long from, final int length, final long key, final ShapeTable table) {
    openAgain(source, from, length, key, table);
    checkLinks();
    checkLinksOfShapes();
  }

  /** As {@link #open} for a body in the memory of a page, whose links were checked when it came there. */
  void openAgain(final MemorySegment source, final long from, final int length, final long key, final ShapeTable table) {
    memory = source;
    bodyAt = from;
    end = length;
    at = 0;
    pageKey = key;
    firstKey = key << Integer.numberOfTrailingZeros(RowRecords.SLOTS);
    require(length >= RowPageLayout.HEADER_BYTES, "its body ends in the header");
    final long header = bitsAt(0, Long.SIZE);
    at = RowPageLayout.HEADER_BYTES;
    flags = (int) header & 0xFF;
    if ((header & RowPageLayout.ZERO_HEADER_BITS) != 0 || (flags & ~RowPageLayout.KNOWN_FLAGS) != 0) {
      throw damage("its header has a bit that is not assigned");
    }
    rows = ((int) (header >>> RowPageLayout.ROWS_SHIFT) & RowPageLayout.TEN_BITS) + 1;
    shapes = RowPageLayout.shapesOf(header);
    readShapes(table);
    readCodes();
    readGaps((int) (header >>> RowPageLayout.FIRST_SLOT_SHIFT) & RowPageLayout.TEN_BITS);
    for (int lane = 0; lane < LANES; lane++) {
      if (lane < LINK_LANES) {
        readLinkLane(lane);
      } else {
        readRevisionLane(lane);
      }
    }
    readListed();
    readLabels();
    readHashes();
    readColumns();
    placeRowWords();
    for (int shape = 0; shape < shapes; shape++) {
      readValueWords(shape);
    }
    bytesOfPacked = 0;
    readDictionaries();
    if (has(RowPageLayout.FLAG_OWN_TEXTS)) {
      ownAt = at;
      ownBytes = end - at;
      at = end;
      require(startWidth == Math.max(1, bits(ownBytes)), "the width of its text starts does not fit its texts");
    }
    if (at != end) {
      throw damage((end - at) + " bytes follow its last field");
    }
  }

  /** The page has its body in other memory from here on. */
  void moveTo(final MemorySegment target) {
    memory = target;
    bodyAt = 0;
  }

  /**
   * The bits of a value that is inside the body. One long has them all: a value of more than
   * {@link RowPageLayout#MAX_SHARED_BITS} bits has 64 and begins at a whole byte (FMT-264).
   */
  private long bitsAt(final long bit, final int width) {
    return memory.get(LE.LONG, bodyAt + (bit >>> 3)) >>> (bit & 7) & LaneKernels.mask(width);
  }

  private boolean has(final int flag) {
    return (flags & flag) != 0;
  }

  private void require(final boolean holds, final String broken) {
    if (!holds) {
      throw damage(broken);
    }
  }

  SirixIOException damage(final String what) {
    return new SirixIOException("Damaged row page " + pageKey + ": " + what);
  }

  private SirixIOException tooShort(final String field) {
    return damage("it ends in its " + field);
  }

  /** Take the next bytes of the body. */
  private int take(final long bytes, final String field) {
    if (bytes > end - at) {
      throw tooShort(field);
    }
    final int from = at;
    at += (int) bytes;
    return from;
  }

  /** Read an unsigned field of 1, 2 or 4 bytes. */
  private int readUnsigned(final int bytes, final String field) {
    return (int) unsigned(take(bytes, field), bytes);
  }

  private long unsigned(final int from, final int bytes) {
    return bitsAt((long) from << 3, bytes * Byte.SIZE);
  }

  private long signed(final int from, final int bytes) {
    final int free = Long.SIZE - bytes * Byte.SIZE;
    return unsigned(from, bytes) << free >> free;
  }

  private long value(final int laneAt, final int width, final int index) {
    return bitsAt(((long) laneAt << 3) + (long) index * width, width);
  }

  /** Take the bytes of a lane; the bits behind its last value are zero. */
  private int takeLane(final int count, final int width, final String field) {
    final int from = take(RowPageLayout.laneBytes(count, width), field);
    final int used = (int) ((long) count * width & 7);
    if (used != 0 && unsigned(at - 1, 1) >>> used != 0) {
      throw damage("a bit behind the last value of its " + field + " is set");
    }
    return from;
  }

  private void readShapes(final ShapeTable table) {
    require(shapes <= rows, "it has more shapes than rows");
    anyListed = false;
    for (int shape = 0; shape < shapes; shape++) {
      final int number = readUnsigned(RowPageLayout.SHAPE_NUMBER_BYTES, "shapes");
      if (number >= table.size()) {
        throw damage("it names shape " + number + ", the shape table has " + table.size());
      }
      shapeNumber[shape] = number;
      sorted[shape] = number;
      rowsOfShape[shape] = 0;
    }
    Arrays.sort(sorted, 0, shapes);
    for (int shape = 1; shape < shapes; shape++) {
      require(sorted[shape] != sorted[shape - 1], "it names a shape twice");
    }
    // In the order of their numbers no shape is read over that the page names too.
    final ShapeStore store = table.with(sorted, shapes);
    entries = store.entries;
    fieldsOfValues = store.fieldOfValue;
    fields = store.fields;
    for (int shape = 0; shape < shapes; shape++) {
      final int number = shapeNumber[shape];
      final long found = store.directory[number];
      firstLongOfShape[shape] = ShapeStore.firstLongOf(found);
      recordsOfShape[shape] = ShapeStore.recordsOf(found);
      firstValueOfShape[shape] = store.firstValue[number];
      valuesOfShape[shape] = ShapeStore.valuesOf(found);
      listedOfShape[shape] = ShapeStore.listedOf(found);
      anyListed |= listedOfShape[shape] != 0;
    }
  }

  private void readCodes() {
    final int width = bits(shapes - 1L);
    final int lane = takeLane(rows, width, "shape codes");
    int used = 0;
    for (int row = 0; row < rows; row++) {
      final int shape = (int) value(lane, width, row);
      require(shape <= used && shape < shapes, "its shapes are not in the order of their first use");
      if (shape == used) {
        used++;
      }
      shapeOfRow[row] = shape;
      rankOfRow[row] = rowsOfShape[shape]++;
    }
    require(used == shapes, "it names a shape that no row has");
  }

  private void readGaps(final int firstSlot) {
    final boolean asLane = has(RowPageLayout.FLAG_GAP_LANE);
    final boolean asList = has(RowPageLayout.FLAG_GAP_LIST);
    require(!asLane || !asList, "it has its gaps as a lane and as a list");
    int left = 0;
    int from = 0;
    if (asLane) {
      from = takeLane(rows, GAP_LANE_BITS, "gaps");
    } else if (asList) {
      left = readUnsigned(Short.BYTES, "gaps");
      // A list that is too long has a row that does not ascend, which the end of the loop below finds.
      require(left > 0, "its list of gaps has an impossible length");
      from = takeLane(left, GAP_LIST_BITS, "gaps");
    }
    int next = firstSlot;
    int gap = 0;
    for (int row = 0; row < rows; row++) {
      if (asLane) {
        final int start = (int) value(from, GAP_LANE_BITS, row);
        require(row == 0
            ? start == firstSlot
            : start >= next, "its rows overlap");
        next = start;
      } else if (gap < left && (value(from, GAP_LIST_BITS, gap) & RowPageLayout.TEN_BITS) == row) {
        final int start = (int) (value(from, GAP_LIST_BITS, gap++) >>> GAP_LANE_BITS);
        require(row > 0 && start > next, "it lists a gap that is none");
        next = start;
      }
      slotOfRow[row] = next;
      next += recordsOfShape[shapeOfRow[row]];
      require(next <= RowRecords.SLOTS, "a row ends behind the last slot");
    }
    require(gap == left, "its list of gaps does not ascend");
  }

  private void readLinkLane(final int lane) {
    final int descriptor = readUnsigned(Short.BYTES, "link lanes");
    final int width = descriptor & RowPageLayout.WIDTH_MASK;
    final boolean withNull = (descriptor & RowPageLayout.LINK_NULL) != 0;
    final boolean withOutliers = (descriptor & RowPageLayout.LINK_OUTLIERS) != 0;
    final int size = 1 << (descriptor >>> RowPageLayout.LINK_OUTLIER_SHIFT & 3);
    require((descriptor & RowPageLayout.LINK_ZERO_BITS) == 0 && width <= RowPageLayout.MAX_SHARED_BITS
        && (withOutliers || size == 1), "a link lane has an unknown form");
    laneWidth[lane] = width;
    revisionsAt[lane] = 0;
    outliers[lane] = 0;
    nullCode[lane] = withNull
        ? 0
        : NO_CODE;
    outlierCode[lane] = NO_CODE;
    relative[lane] = false;
    laneBase[lane] = 0;
    if (descriptor == RowPageLayout.LINK_NULL) {
      return;
    }
    relative[lane] = (descriptor & RowPageLayout.LINK_RELATIVE) != 0;
    laneBase[lane] = readSigned(descriptor >>> RowPageLayout.LINK_BASE_SHIFT & 3, "link lanes");
    if (!withOutliers) {
      return;
    }
    outlierCode[lane] = withNull
        ? 1
        : 0;
    final int count = readUnsigned(Short.BYTES, "outliers");
    // The base is the target of a row, so one row at least is no outlier.
    require(count > 0 && count < rows, "a link lane has an impossible number of outliers");
    outliers[lane] = count;
    outlierSize[lane] = size;
    outliersAt[lane] = take((long) count * (Short.BYTES + size), "outliers");
  }

  private long readSigned(final int sizeCode, final String field) {
    final int bytes = 1 << sizeCode;
    return signed(take(bytes, field), bytes);
  }

  private void readRevisionLane(final int lane) {
    final int descriptor = readUnsigned(Short.BYTES, REVISION_LANES);
    final int width = descriptor & RowPageLayout.WIDTH_MASK;
    require((descriptor & RowPageLayout.REVISION_ZERO_BITS) == 0 && width <= REVISION_BITS,
        "a revision lane has an unknown form");
    final int sizeCode = descriptor >>> RowPageLayout.REVISION_SIZE_SHIFT & 3;
    laneWidth[lane] = width;
    if ((descriptor & RowPageLayout.REVISION_DICTIONARY) == 0) {
      revisionsAt[lane] = 0;
      laneBase[lane] = readSigned(sizeCode, REVISION_LANES);
      return;
    }
    final int count = readUnsigned(1, REVISION_LANES);
    // A count of 0 would need 64 bits, which no revision lane has.
    require(count <= RowPageLayout.MAX_REVISIONS_IN_DICTIONARY && width == bits(count - 1L),
        "a dictionary of revisions has an impossible size");
    laneBase[lane] = 0;
    revisions[lane] = count;
    revisionSize[lane] = 1 << sizeCode;
    revisionsAt[lane] = take((long) count << sizeCode, REVISION_LANES);
  }

  /** Read the list, whose entries are those that the shapes of the rows ask for. */
  private void readListed() {
    listed = 0;
    if (has(RowPageLayout.FLAG_LISTED)) {
      final int head = readUnsigned(Short.BYTES, "listed values");
      listed = head & RowPageLayout.LISTED_COUNT_MASK;
      listedSize = 1 << (head >>> RowPageLayout.LISTED_SIZE_SHIFT);
      require(listed > 0, "its list of values has an impossible length");
      listedAt = take((long) listed * (Short.BYTES + listedSize), "listed values");
    }
    int next = 0;
    for (int row = 0; row < rows && anyListed; row++) {
      final int shape = shapeOfRow[row];
      for (int recordIndex = 0; recordIndex < listedOfShape[shape]; recordIndex++) {
        int missing = ShapeEntry.listed(entries, firstLongOfShape[shape] + recordIndex * ShapeEntry.LONGS);
        for (; missing != 0; missing &= missing - 1) {
          final int what = Integer.numberOfTrailingZeros(missing);
          final int key = slotOfRow[row] + recordIndex << RowPageLayout.LISTED_SLOT_SHIFT | what;
          if (what == RowPageLayout.LISTED_KEY) {
            next = readListedKeys(firstLongOfShape[shape] + recordIndex * ShapeEntry.LONGS, key, next);
            continue;
          }
          requireListed(next, key);
          if (what < RowPageLayout.LISTED_CHILDREN) {
            requireKey(firstKey + slotOfRow[row] + recordIndex + listedValue(next));
          } else {
            require(listedValue(next) >= 0, "a listed count is negative");
          }
          next++;
        }
      }
    }
    require(next == listed, LIST_DOES_NOT_FIT);
  }

  private void requireListed(final int place, final int key) {
    require(place < listed && unsigned(listedAt + place * Short.BYTES, Short.BYTES) == key,
        LIST_DOES_NOT_FIT);
  }

  /** The entries for the namespaces and attributes of an element that its shape does not have; they all have one key. */
  private int readListedKeys(final int entry, final int key, final int first) {
    int next = first;
    final int keys = ShapeExtension.namespaces(entries, entry) + ShapeExtension.attributes(entries, entry);
    for (int index = 0; index < keys; index++) {
      if (ShapeExtension.key(entries, entry, index) == ShapeEntry.LISTED) {
        requireListed(next, key);
        requireKey(firstKey + (key >>> RowPageLayout.LISTED_SLOT_SHIFT) + listedValue(next));
        next++;
      }
    }
    return next;
  }

  /** A value of the list, by its place. */
  long listedValue(final int index) {
    return signed(listedAt + listed * Short.BYTES + index * listedSize, listedSize);
  }

  private void readColumns() {
    columns.clear(fields);
    for (int shape = 0; shape < shapes; shape++) {
      final int first = firstValueOfShape[shape];
      columns.addShape(fieldsOfValues, first, first + valuesOfShape[shape], rowsOfShape[shape]);
    }
    startWidth = 0;
    if (has(RowPageLayout.FLAG_OWN_TEXTS)) {
      startWidth = readUnsigned(1, "width of its text starts");
      requirePosition(startWidth);
    }
    boolean own = false;
    for (int column = 0; column < columns.columns; column++) {
      final int descriptorAt = at << WORD_DESCRIPTOR_SHIFT;
      final int word = ValueClass.isBytes(columns.classOfColumn[column])
          ? readTextColumn(column)
          : readNumberColumn(column);
      wordOfColumn[column] = WORD_IN_USE | descriptorAt | word;
      own |= (word & WORD_OWN_TEXTS) != 0;
    }
    require(own == has(RowPageLayout.FLAG_OWN_TEXTS), "its flags and its columns differ on own texts");
  }

  /** Check the descriptor of a number column, and return its width. */
  private int readNumberColumn(final int column) {
    return readNumberDescriptor(columns.classOfColumn[column] != ValueClass.TIME_MILLIS);
  }

  /** Check the descriptor of numbers, and return their width. */
  private int readNumberDescriptor(final boolean divisible) {
    final int descriptor = readUnsigned(Short.BYTES, COLUMNS);
    final int width = descriptor >>> RowPageLayout.COLUMN_WIDTH_SHIFT & RowPageLayout.WIDTH_MASK;
    require((descriptor & RowPageLayout.NUMBER_ZERO_BITS) == 0
        && (width <= RowPageLayout.MAX_SHARED_BITS || width == Long.SIZE), "a number column has an unknown form");
    take(1L << (descriptor & RowPageLayout.NUMBER_SIZE_MASK), COLUMNS);
    if ((descriptor & RowPageLayout.NUMBER_DIVISOR) != 0) {
      final long divisor = unsigned(take(Integer.BYTES, COLUMNS), Integer.BYTES);
      require(divisor > 1 && divisor <= RowPageLayout.MAX_DIVISOR && divisible,
          "a number column has an impossible divisor");
    }
    return width;
  }

  private int widthOfColumn(final int column) {
    return wordOfColumn[column] & WORD_WIDTH;
  }

  private boolean hasOwnTexts(final int column) {
    return (wordOfColumn[column] & WORD_OWN_TEXTS) != 0;
  }

  /** The base of a number column. */
  private long base(final int column) {
    return baseAt(wordOfColumn[column] >>> WORD_DESCRIPTOR_SHIFT);
  }

  private long baseAt(final int descriptorAt) {
    return signed(descriptorAt + Short.BYTES, 1 << ((int) unsigned(descriptorAt, 1) & RowPageLayout.NUMBER_SIZE_MASK));
  }

  /** The divisor of a number column, 1 for one without. */
  private long divisor(final int column) {
    return divisorAt(wordOfColumn[column] >>> WORD_DESCRIPTOR_SHIFT);
  }

  private long divisorAt(final int descriptorAt) {
    final int descriptor = (int) unsigned(descriptorAt, Short.BYTES);
    return (descriptor & RowPageLayout.NUMBER_DIVISOR) == 0
        ? 1
        : unsigned(descriptorAt + Short.BYTES + (1 << (descriptor & RowPageLayout.NUMBER_SIZE_MASK)), Integer.BYTES);
  }

  /**
   * Get ready for {@link #number}. Who wants the places of a few columns does not need this, and it touches four cache lines for
   * eight columns.
   */
  void readNumbers() {
    for (int column = 0; column < columns.columns; column++) {
      if (!ValueClass.isBytes(columns.classOfColumn[column])) {
        final long divisor = divisor(column);
        baseOfColumn[column] = base(column);
        divisorOfColumn[column] = divisor;
        largestCode[column] = divisor == 1
            ? -1
            : Long.MAX_VALUE / divisor;
      }
    }
  }

  /** Check the descriptor of a text column, and return its width, with a mark for own texts. */
  private int readTextColumn(final int column) {
    final int descriptor = readUnsigned(Short.BYTES, COLUMNS);
    if ((descriptor & RowPageLayout.TEXT_RESERVED_BITS) != 0) {
      throw damage(FormatReservations.refusedTextColumnMessage());
    }
    final int width = descriptor >>> RowPageLayout.COLUMN_WIDTH_SHIFT & RowPageLayout.WIDTH_MASK;
    final int form = descriptor & (1 << RowPageLayout.COLUMN_WIDTH_SHIFT) - 1;
    require(descriptor >>> RowPageLayout.COLUMN_WIDTH_SHIFT == width, UNKNOWN_TEXT_COLUMN);
    packedAs[column] = 0;
    if ((form & (RowPageLayout.TEXT_NUMBERS | RowPageLayout.TEXT_LETTERS)) != 0) {
      return readPackedColumn(column, form, width);
    }
    require((form & ~RowPageLayout.TEXT_OWN) == 0, UNKNOWN_TEXT_COLUMN);
    if ((descriptor & RowPageLayout.TEXT_OWN) != 0) {
      requirePosition(width);
      return width | WORD_OWN_TEXTS;
    }
    offsetWidth[column] = readUnsigned(1, COLUMNS);
    requirePosition(offsetWidth[column]);
    different[column] = readUnsigned(Short.BYTES, COLUMNS);
    require(different[column] > 0 && different[column] < columns.valuesOfColumn[column]
        && width == bits(different[column] - 1L), "a dictionary of texts has an impossible size");
    return width;
  }

  /** Read the descriptor of a packed column, and return the width of what the values have in their words. */
  private int readPackedColumn(final int column, final int form, final int width) {
    final boolean numbers = (form & RowPageLayout.TEXT_NUMBERS) != 0;
    final boolean inDictionary = (form & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0;
    final boolean divided = (form & RowPageLayout.TEXT_DIVISOR) != 0;
    final int size = form >>> RowPageLayout.TEXT_BASE_SHIFT & RowPageLayout.NUMBER_SIZE_MASK;
    final boolean decimals = columns.classOfColumn[column] == ValueClass.NUMBER_BYTES;
    require((form & RowPageLayout.TEXT_OWN) == 0 && (numbers
        ? (form & RowPageLayout.TEXT_LETTERS) == 0 && !(divided && (inDictionary || decimals))
        : !divided && size == 0 && !decimals), UNKNOWN_TEXT_COLUMN);
    require(numbers
        ? width <= RowPageLayout.MAX_SHARED_BITS || width == Long.SIZE
        : width > 0 && width <= PackedLetters.MOST_WIDTH, "a packed column has an impossible width");
    packedAs[column] = form;
    packedWidth[column] = width;
    baseSize[column] = size;
    divisorOfColumn[column] = 1;
    final int values = columns.valuesOfColumn[column];
    if (inDictionary) {
      different[column] = readUnsigned(Short.BYTES, COLUMNS);
      require(different[column] > 1 && different[column] < values, "a dictionary of a packed column has an impossible size");
      return bits(different[column] - 1L);
    }
    different[column] = values;
    if (!numbers) {
      return 0;
    }
    readNumberHead(column, decimals, COLUMNS);
    if (divided) {
      divisorOfColumn[column] = unsigned(take(Integer.BYTES, COLUMNS), Integer.BYTES);
      require(divisorOfColumn[column] > 1 && divisorOfColumn[column] <= RowPageLayout.MAX_TEXT_DIVISOR,
          "a packed column has an impossible divisor");
    }
    return width;
  }

  private void readNumberHead(final int column, final boolean decimals, final String field) {
    largestScale[column] = 0;
    scaleBits[column] = 0;
    if (decimals) {
      largestScale[column] = readUnsigned(1, field);
      scaleBits[column] = readUnsigned(1, field);
      require(largestScale[column] <= DecimalBytes.MOST_SCALE && scaleBits[column] <= bits(largestScale[column])
          && scaleBits[column] <= packedWidth[column], "a column of decimal numbers has an impossible scale");
    }
    baseOfColumn[column] = readSigned(baseSize[column], field);
  }

  /** Read what a packed column has in the place of a dictionary. */
  private void readPackedLane(final int column) {
    final boolean decimals = columns.classOfColumn[column] == ValueClass.NUMBER_BYTES;
    final int values = columns.valuesOfColumn[column];
    if ((packedAs[column] & RowPageLayout.TEXT_LETTERS) != 0) {
      bytesOfPacked += values * readLetters(column);
      return;
    }
    if ((packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0) {
      readNumberHead(column, decimals, DICTIONARIES);
      textsAt[column] = takeLane(different[column], packedWidth[column], DICTIONARIES);
    }
    bytesOfPacked += values * WholeNumberText.MOST_LENGTH;
  }

  /** Read the head of the letters and check it, take their lane, and return the length of the texts. */
  private int readLetters(final int column) {
    headAt[column] = take(PackedLetters.HEAD_BYTES, LETTERS);
    final long head = unsigned(headAt[column], Integer.BYTES) | unsigned(headAt[column] + Integer.BYTES,
        PackedLetters.HEAD_BYTES - Integer.BYTES) << Integer.SIZE;
    final int length = PackedLetters.length(head);
    final int between = PackedLetters.between(head);
    final int middle = PackedLetters.middle(head);
    final int letters = length - PackedLetters.front(head) - middle;
    require(length >= PackedLetters.LEAST_LENGTH && length <= PackedLetters.MOST_LENGTH && letters > 0,
        "packed texts have an impossible length");
    require(middle == 0
        ? between == 0
        : middle >= PackedLetters.LEAST_MIDDLE && between > 0 && between <= letters,
        "packed texts have an impossible part in common");
    final int steps = PackedLetters.steps(head);
    require(steps <= PackedLetters.MOST_STEPS, "packed texts have letters in too many runs");
    final int stepsAt = take((long) steps * PackedLetters.STEP_BYTES, LETTERS);
    int code = 0;
    int largest = PackedLetters.first(head) + (1 << packedWidth[column]) - 1;
    for (int i = 0; i < steps; i++) {
      final long step = unsigned(stepsAt + i * PackedLetters.STEP_BYTES, PackedLetters.STEP_BYTES);
      require(PackedLetters.stepCode(step) > code && PackedLetters.stepSize(step) > 0,
          "the runs of the letters of packed texts do not ascend");
      code = PackedLetters.stepCode(step);
      largest += PackedLetters.stepSize(step);
    }
    require(code >>> packedWidth[column] == 0 && largest <= PackedLetters.LARGEST_LETTER,
        "packed texts have letters that are none");
    take(PackedLetters.front(head) + (long) middle, LETTERS);
    bitsOfText[column] = letters * packedWidth[column];
    textsAt[column] = takeLane(different[column], bitsOfText[column], LETTERS);
    writtenDistance[column] = length;
    return length;
  }

  private void requirePosition(final int width) {
    require(width > 0 && width <= MAX_POSITION_BITS, "a text column has an impossible width");
  }

  private void placeRowWords() {
    int from = 0;
    while (from < LANES) {
      int to = from;
      int width = 0;
      do {
        width += laneWidth[to++];
      } while (to < LANES && width + laneWidth[to] <= GROUP_BITS);
      long bit = (long) takeLane(rows, width, "row words") << 3;
      for (int lane = from; lane < to; lane++) {
        laneBit[lane] = bit;
        laneStride[lane] = width;
        bit += laneWidth[lane];
      }
      from = to;
    }
  }

  /** Find where the groups of a shape are. The places in them are found when somebody asks for them. */
  private void readValueWords(final int shape) {
    groupsAt[shape] = at;
    final int last = columns.firstPlace[shape + 1];
    for (int from = columns.firstPlace[shape]; from < last; from = groupEnd) {
      measureGroup(from, last);
      takeLane(rowsOfShape[shape], groupWidth, "value words");
    }
  }

  /** Find the {@link #groupEnd} of the group that starts with a place, and its {@link #groupWidth}: the distance of two rows. */
  // Sonar S135: the exits of this hot loop are its compiled shape. Funnelling them through one exit
  // adds a flag test to every step.
  @SuppressWarnings("java:S135")
  private void measureGroup(final int from, final int last) {
    int width = 0;
    int marks = 0;
    int to = from;
    for (; to < last; to++) {
      final int column = columns.columnOfPlace[to];
      if (column == RowColumns.NO_COLUMN) {
        continue;
      }
      // The first text of its own that a group has brings the start of the texts with it.
      final int word = wordOfColumn[column];
      final int more = (word & WORD_WIDTH) + ((word & ~marks & WORD_OWN_TEXTS) != 0
          ? startWidth
          : 0);
      // A single value may be wider than a group.
      if (width + more > GROUP_BITS && (marks & WORD_IN_USE) != 0) {
        break;
      }
      marks |= word;
      width += more;
    }
    groupEnd = to;
    groupWidth = width;
  }

  /**
   * Find the places of the values of a shape, for {@link #writeValue}, {@link #number} and {@link #findText}.
   *
   * @param wanted a place of the shape, so that only those in its group are found, or {@link #ALL_PLACES}
   */
  void placeValues(final int shape, final int wanted) {
    final int last = columns.firstPlace[shape + 1];
    int groupAt = groupsAt[shape];
    for (int from = columns.firstPlace[shape]; from < last; from = groupEnd) {
      measureGroup(from, last);
      if (wanted < groupEnd) {
        placeGroup(from, groupEnd, groupWidth, (long) groupAt << 3);
        if (wanted != ALL_PLACES) {
          return;
        }
      }
      groupAt += (int) RowPageLayout.laneBytes(rowsOfShape[shape], groupWidth);
    }
  }

  private void placeGroup(final int from, final int to, final int stride, final long groupBit) {
    long bit = groupBit;
    long start = 0;
    int front = NO_PLACE;
    for (int place = from; place < to; place++) {
      final int column = columns.columnOfPlace[place];
      if (column == RowColumns.NO_COLUMN) {
        continue;
      }
      if (hasOwnTexts(column)) {
        if (front == NO_PLACE) {
          start = bit;
          bit += startWidth;
        }
        startBit[place] = start;
        ownInFront[place] = front;
        front = place;
      }
      placeBit[place] = bit;
      placeStride[place] = stride;
      bit += widthOfColumn(column);
    }
  }

  // Sonar S135: the exits of this hot loop are its compiled shape. Funnelling them through one exit
  // adds a flag test to every step.
  @SuppressWarnings("java:S135")
  private void readDictionaries() {
    for (int column = 0; column < columns.columns; column++) {
      if (!ValueClass.isBytes(columns.classOfColumn[column]) || hasOwnTexts(column)) {
        continue;
      }
      if (packedAs[column] != 0) {
        readPackedLane(column);
        continue;
      }
      final int width = offsetWidth[column];
      offsetsAt[column] = takeLane(different[column] + 1, width, DICTIONARIES);
      long offset = value(offsetsAt[column], width, 0);
      require(offset == 0, "a dictionary does not start at 0");
      for (int text = 1; text <= different[column]; text++) {
        final long next = value(offsetsAt[column], width, text);
        require(next >= offset, "the offsets of a dictionary descend");
        offset = next;
      }
      textsAt[column] = take(offset, DICTIONARIES);
    }
  }

  /** The kinds without links have none, and the outliers are the rows with the code of one. */
  private void checkLinks() {
    for (int lane = 0; lane < LINK_LANES; lane++) {
      final boolean leadsToKeys = leadsToKeys(lane);
      final int withLink = lane == RowRecords.PARENT
          ? RowRecordKinds.SIBLINGS | RowRecordKinds.PARENT_ONLY
          : RowRecordKinds.SIBLINGS;
      int next = 0;
      for (int row = 0; row < rows; row++) {
        final long code = laneCode(lane, row);
        final int kind = ShapeEntry.kind(entries[firstLongOfShape[shapeOfRow[row]]]);
        require(code == nullCode[lane] || RowRecordKinds.has(kind, withLink),
            "a row has a link that its root cannot have");
        if (code == outlierCode[lane]) {
          require(next < outliers[lane] && outlierRow(lane, next) == row, "its list of outliers does not fit its rows");
          requireKey(firstKey + slotOfRow[row] + outlierValue(lane, next));
          next++;
        } else if (!leadsToKeys && code != nullCode[lane]) {
          requireKey(target(lane, row, code));
        }
      }
      require(next == outliers[lane], "its list of outliers does not fit its rows");
    }
    for (int lane = LINK_LANES; lane < LANES; lane++) {
      for (int row = 0; row < rows; row++) {
        final long code = laneCode(lane, row);
        final boolean removed =
            ShapeEntry.kind(entries[firstLongOfShape[shapeOfRow[row]]]) == RowRecordKinds.REMOVED;
        require(!removed || code == 0, "a removed marker has a revision");
        require(revisionsAt[lane] == 0 || code < revisions[lane], "a row names a revision that its lane does not have");
      }
    }
  }

  /**
   * Whether no code of a lane can lead to a number that is no node key, whatever the codes are. This is so in
   * all lanes but some of page 0, so that nobody has to look at the target of each row.
   */
  private boolean leadsToKeys(final int lane) {
    final long smallest = relative[lane]
        ? firstKey + laneBase[lane]
        : laneBase[lane];
    // Neither the slot nor the code of a row goes beyond the largest long.
    return smallest >= 0 && smallest <= Long.MAX_VALUE - RowRecords.SLOTS - (1L << laneWidth[lane]);
  }

  /**
   * Check the links that are part of a shape. They lead to a record of the shape, to the slot behind it or at most
   * {@link ShapeEntry#NEAR} node keys away, so only the first records of page 0 can lead in front of node 0.
   */
  private void checkLinksOfShapes() {
    if (firstKey != 0) {
      return;
    }
    for (int row = 0; row < rows && slotOfRow[row] < ShapeEntry.NEAR; row++) {
      final int shape = shapeOfRow[row];
      final int records = Math.min(recordsOfShape[shape], ShapeEntry.NEAR - slotOfRow[row]);
      for (int recordIndex = 0; recordIndex < records; recordIndex++) {
        final int entry = firstLongOfShape[shape] + recordIndex * ShapeEntry.LONGS;
        final long name = entries[entry + ShapeEntry.NAME];
        final long links = entries[entry + ShapeEntry.LINKS];
        final int slot = slotOfRow[row] + recordIndex;
        requireKeyInFront(slot, ShapeEntry.parent(name));
        requireKeyInFront(slot, ShapeEntry.rightSibling(name));
        requireKeyInFront(slot, ShapeEntry.leftSibling(links));
        requireKeyInFront(slot, ShapeEntry.firstChild(links));
        requireKeyInFront(slot, ShapeEntry.lastChild(links));
        if (ShapeExtension.isThere(entries[entry + ShapeEntry.COUNTS])) {
          checkKeysOfElement(slot, entry);
        }
      }
    }
  }

  private void checkKeysOfElement(final int slot, final int entry) {
    final int keys = ShapeExtension.namespaces(entries, entry) + ShapeExtension.attributes(entries, entry);
    for (int index = 0; index < keys; index++) {
      requireKeyInFront(slot, ShapeExtension.key(entries, entry, index));
    }
  }

  private void requireKeyInFront(final int slot, final int stored) {
    if (stored > ShapeEntry.IN_LANE) {
      requireKey(slot + (long) stored);
    }
  }

  private long laneCode(final int lane, final int row) {
    return bitsAt(laneBit[lane] + (long) row * laneStride[lane], laneWidth[lane]);
  }

  private int outlierRow(final int lane, final int index) {
    return (int) unsigned(outliersAt[lane] + index * Short.BYTES, Short.BYTES);
  }

  /** The base of a lane as a {@link RowPage} has it. */
  long baseOfLane(final int lane) {
    return laneBase[lane];
  }

  /** The other long of a lane in a {@link RowPage}. */
  long placeOfLane(final int lane) {
    long place = laneBit[lane] | (long) laneStride[lane] << RowPage.LANE_STRIDE_SHIFT
        | (long) laneWidth[lane] << RowPage.LANE_WIDTH_SHIFT;
    if (lane >= LINK_LANES) {
      return revisionsAt[lane] == 0
          ? place
          : place | RowPage.LANE_DICTIONARY | list(revisionsAt[lane], revisionSize[lane]);
    }
    if (nullCode[lane] != NO_CODE) {
      place |= RowPage.LANE_NULL | 1L << RowPage.LANE_MARKS_SHIFT;
    }
    if (outlierCode[lane] != NO_CODE) {
      // In front of the list is its length.
      place = place + (1L << RowPage.LANE_MARKS_SHIFT) | RowPage.LANE_OUTLIERS
          | list(outliersAt[lane] - Short.BYTES, outlierSize[lane]);
    }
    return relative[lane]
        ? place | RowPage.LANE_RELATIVE
        : place;
  }

  private static long list(final int listAt, final int size) {
    return (long) listAt << RowPage.LANE_LIST_SHIFT | (long) Integer.numberOfTrailingZeros(size) << RowPage.LANE_SIZE_SHIFT;
  }

  // ==================== LABELS ====================

  boolean hasLabels() {
    return has(RowPageLayout.FLAG_LABELS);
  }

  private void readLabels() {
    labelsBeside = null;
    if (!hasLabels()) {
      return;
    }
    labelStep = readUnsigned(Integer.BYTES, LABELS);
    require(labelStep > 0 && (labelStep & 1) == 0, "the step of its labels is not even, or none");
    final int prefixes = readUnsigned(Short.BYTES, LABELS);
    require(prefixes > 0 && prefixes <= rows, "its labels have an impossible number of prefixes");
    prefixOffsetWidth = readUnsigned(1, LABELS);
    final int descriptorAt = at;
    labelBits = readNumberDescriptor(true);
    baseOfLabels = baseAt(descriptorAt);
    divisorOfLabels = divisorAt(descriptorAt);
    prefixBits = bits(prefixes - 1L);
    require(labelBits <= Integer.SIZE && prefixOffsetWidth <= MAX_POSITION_BITS, "its labels have an impossible width");
    labelsAt = takeLane(rows, prefixBits + labelBits, LABELS);
    prefixOffsetsAt = takeLane(prefixes + 1, prefixOffsetWidth, LABELS);
    require(prefixOffset(0) == 0, PREFIXES_DO_NOT_FIT);
    final int bytes = prefixOffset(prefixes);
    require(prefixOffsetWidth == Math.max(1, bits(bytes)), PREFIXES_DO_NOT_FIT);
    prefixesAt = take(bytes, LABELS);
    for (int prefix = 0; prefix < prefixes; prefix++) {
      checkPrefix(prefix);
    }
    requireDifferent(prefixes);
    readLabelsBeside();
    placeSteps();
    checkLabels(prefixes);
  }

  /** The labels of records without a row, of which most pages have none. That the page names their overflow pages is checked with its references. */
  private void readLabelsBeside() {
    final int count = readUnsigned(Short.BYTES, LABELS);
    if (count == 0) {
      return;
    }
    require(count < RowRecords.SLOTS, "it has more labels beside its rows than slots");
    require(count * LEAST_BYTES_BESIDE <= end - at, "it ends in the labels beside its rows");
    final LabelsBesideRows beside = new LabelsBesideRows(count);
    int before = -1;
    for (int index = 0; index < count; index++) {
      final int slot = readUnsigned(Short.BYTES, LABELS);
      require(slot > before && slot < RowRecords.SLOTS, "the slots of the labels beside its rows do not ascend");
      final int length = readUnsigned(Short.BYTES, LABELS);
      final int from = take(length, LABELS);
      require(length > 0 && RowLabels.lastDivision(memory, bodyAt + from, length) >= 0, BAD_LABEL);
      beside.add(slot, memory, bodyAt + from, length);
      before = slot;
    }
    labelsBeside = beside;
  }

  @Nullable LabelsBesideRows labelsBeside() {
    return labelsBeside;
  }

  private int prefixOffset(final int prefix) {
    return (int) value(prefixOffsetsAt, prefixOffsetWidth, prefix);
  }

  /** A prefix is the encoding of divisions that a row page can have. */
  private void checkPrefix(final int prefix) {
    final int start = prefixOffset(prefix);
    final int behind = prefixOffset(prefix + 1);
    require(behind >= start && prefixesAt + (long) behind <= at, PREFIXES_DO_NOT_FIT);
    require(behind == start
        || RowLabels.lastDivision(memory, bodyAt + prefixesAt + start, behind - start) >= 0,
        BAD_LABEL);
  }

  /** No two prefixes are equal. */
  private void requireDifferent(final int prefixes) {
    if (prefixes == 1) {
      return;
    }
    Arrays.fill(prefixTable, 0);
    for (int prefix = 0; prefix < prefixes; prefix++) {
      final int length = prefixOffset(prefix + 1) - prefixOffset(prefix);
      final long start = bodyAt + prefixesAt + prefixOffset(prefix);
      int slot = (int) RowBytes.hash(memory, start, length) & prefixTable.length - 1;
      for (; prefixTable[slot] != 0; slot = slot + 1 & prefixTable.length - 1) {
        final int other = prefixTable[slot] - 1;
        require(prefixOffset(other + 1) - prefixOffset(other) != length
            || !RowBytes.isEqual(memory, bodyAt + prefixesAt + prefixOffset(other), start, length),
            "two prefixes of its labels are equal");
      }
      prefixTable[slot] = prefix + 1;
    }
  }

  private void placeSteps() {
    int next = 0;
    for (int shape = 0; shape < shapes; shape++) {
      firstStep[shape] = next;
      siblingsOfRoot[shape] =
          RowLabels.writeSteps(entries, firstLongOfShape[shape], recordsOfShape[shape], counts, steps, next);
      require(siblingsOfRoot[shape] >= 0, NO_LABEL_FOLLOWS);
      next += recordsOfShape[shape]; // not more than there are records, as the gaps are read already
      for (int place = firstStep[shape]; place < next; place++) {
        final int inFront = steps[place] & RowLabels.STEP_COUNT;
        require(steps[place] >>> RowLabels.STEP_PARENT_SHIFT == 0
            || (steps[place] & RowLabels.STEP_NO_LABEL) != 0
            || RowLabels.division(inFront, labelStep) < RowLabels.DIVISIONS, NO_LABEL_FOLLOWS);
      }
    }
    firstStep[shapes] = next;
  }

  /** Every row with a label has a prefix and a last division, and each other record of it gets a label from them. */
  private void checkLabels(final int prefixes) {
    int used = 0;
    for (int row = 0; row < rows; row++) {
      final int shape = shapeOfRow[row];
      if ((steps[firstStep[shape]] & RowLabels.STEP_NO_LABEL) != 0) {
        require(value(labelsAt, prefixBits + labelBits, row) == 0, "a row without a label has one");
        continue;
      }
      final int prefix = prefixOfRow(row);
      require(prefix <= used && prefix < prefixes, "the prefixes of its labels are not in the order of their first use");
      if (prefix == used) {
        used++;
      }
      // Each factor has at most 32 bits, and the base is checked first.
      final long code = value(labelsAt, prefixBits + labelBits, row) >>> prefixBits;
      final long most = RowLabels.DIVISIONS - 1L - (long) siblingsOfRoot[shape] * labelStep;
      require(baseOfLabels >= 0 && baseOfLabels <= most
          && Long.compareUnsigned(code * divisorOfLabels, most - baseOfLabels) <= 0, NO_LABEL_FOLLOWS);
    }
    require(used == prefixes, "its labels have a prefix that no row has");
  }

  private int prefixOfRow(final int row) {
    return (int) value(labelsAt, prefixBits + labelBits, row) & (1 << prefixBits) - 1;
  }

  /** The last division of the label of a row that has one. */
  int lastDivision(final int row) {
    return (int) (baseOfLabels + (value(labelsAt, prefixBits + labelBits, row) >>> prefixBits) * divisorOfLabels);
  }

  int labelStep() {
    return labelStep;
  }

  /** The bytes of the label of a row that has one, in front of the last division. */
  int prefixLength(final int row) {
    return prefixOffset(prefixOfRow(row) + 1) - prefixOffset(prefixOfRow(row));
  }

  void copyPrefix(final int row, final byte[] target, final int to) {
    MemorySegment.copy(memory, ValueLayout.JAVA_BYTE, bodyAt + prefixesAt + prefixOffset(prefixOfRow(row)), target, to,
        prefixLength(row));
  }

  /** What {@link RowPage} needs to read a label, in the memory of the page: see {@link RowPage#LABELS_BYTES}. */
  void writeLabels(final MemorySegment target, final long to) {
    target.set(LE.INT, to + RowPage.LABELS_STEP, labelStep);
    target.set(LE.INT, to + RowPage.LABELS_WIDTHS, prefixBits | labelBits << 8 | prefixOffsetWidth << 16);
    target.set(LE.INT, to + RowPage.LABELS_BASE, (int) baseOfLabels);
    target.set(LE.INT, to + RowPage.LABELS_DIVISOR, (int) divisorOfLabels);
    target.set(LE.INT, to + RowPage.LABELS_WORDS, labelsAt);
    target.set(LE.INT, to + RowPage.LABELS_OFFSETS, prefixOffsetsAt);
    target.set(LE.INT, to + RowPage.LABELS_PREFIXES, prefixesAt);
  }

  boolean hasHashes() {
    return has(RowPageLayout.FLAG_HASHES);
  }

  private void readHashes() {
    if (!hasHashes()) {
      return;
    }
    int hashes = 0;
    for (int shape = 0; shape < shapes; shape++) {
      final int ofRow = ShapeEntry.hashesUpTo(entries, firstLongOfShape[shape] + (recordsOfShape[shape] - 1) * ShapeEntry.LONGS);
      hashesOfShape[shape] = hashes | (long) ofRow << Integer.SIZE;
      hashes += ofRow * rowsOfShape[shape]; // not more than there are records, as the gaps are read already
    }
    final int hashesAt = take((long) hashes * Long.BYTES, "hashes");
    for (int shape = 0; shape < shapes; shape++) {
      hashesOfShape[shape] = hashesAt + (hashesOfShape[shape] & 0xFFFF_FFFFL) * Long.BYTES | hashesOfShape[shape] >>> Integer.SIZE << Integer.SIZE;
    }
    int index = 0;
    while (index < hashes && unsigned(hashesAt + index * Long.BYTES, Long.BYTES) == 0) {
      index++;
    }
    require(index < hashes, "it has hashes and each of them is 0");
  }

  /** Where the hashes of the rows of a shape are, and in the high half how many each row has; only if the page {@link #hasHashes}. */
  long placeOfHashes(final int shape) {
    return hashesOfShape[shape];
  }

  /** The hash of a record whose kind has one; only if the page {@link #hasHashes}. */
  long hash(final int row, final int entry) {
    final long place = placeOfHashes(shapeOfRow[row]);
    return unsigned((int) place + (rankOfRow[row] * (int) (place >>> Integer.SIZE)
        + ShapeEntry.hashesInFront(entries[entry + ShapeEntry.LINKS])) * Long.BYTES, Long.BYTES);
  }

  /** Where the listed values are, as a {@link RowPage} has it. */
  long placeOfListed() {
    return listed == 0
        ? 0
        : listedAt | (long) listed << RowPage.LISTED_COUNT_SHIFT
            | (long) Integer.numberOfTrailingZeros(listedSize) << RowPage.LISTED_SIZE_SHIFT;
  }

  /**
   * Write the places of some values of a shape as a {@link RowPage} has them, and the texts of their packed columns.
   *
   * @param from the first value of them
   * @param offset where the place of the first value of the shape belongs
   */
  void writeValues(final int shape, final int from, final int count, final MemorySegment target, final long offset) {
    placeValues(shape, ALL_PLACES);
    final int first = columns.firstPlace[shape];
    for (int place = first + from; place < first + from + count; place++) {
      writeTexts(shape, place);
      writeValue(place, target, offset + (long) (place - first) * RowPage.VALUE_BYTES);
    }
  }

  /** How many records of a shape have a value. */
  int values(final int shape) {
    return columns.firstPlace[shape + 1] - columns.firstPlace[shape];
  }

  /** How many records of a shape have their value in an overflow page. */
  int overflowValues(final int shape) {
    int values = 0;
    for (int place = columns.firstPlace[shape]; place < columns.firstPlace[shape + 1]; place++) {
      if (columns.columnOfPlace[place] == RowColumns.NO_COLUMN) {
        values++;
      }
    }
    return values;
  }

  /** Write the two longs that a {@link RowPage} has for a value whose place was found. */
  void writeValue(final int place, final MemorySegment target, final long offset) {
    RowFormDiagnostics.placeOfValue();
    final int column = columns.columnOfPlace[place];
    long base = 0;
    long where = 0;
    if (column != RowColumns.NO_COLUMN) {
      where = field(place);
      if (!ValueClass.isBytes(columns.classOfColumn[column])) {
        base = base(column);
        final long divisor = divisor(column);
        if (divisor != 1) {
          where |= divisor << RowPage.VALUE_DIVISOR_SHIFT;
        }
      } else if (hasTexts(column)) {
        base = firstOfWritten(place, column, where);
        where = secondOfWritten(place, column, where);
      } else if (packedAs[column] != 0) {
        base = firstOfPacked(place, column);
        where = secondOfPacked(column, where);
      } else if (hasOwnTexts(column)) {
        base = ownAt | (long) ownBytes << RowPage.OWN_BYTES_SHIFT
            | placeBit[place] - startBit[place] << RowPage.OWN_START_BACK_SHIFT;
        where |= (long) startWidth << RowPage.OWN_START_WIDTH_SHIFT;
        final int front = ownInFront[place];
        if (front != NO_PLACE) {
          where |= placeBit[place] - placeBit[front] << RowPage.OWN_FRONT_BACK_SHIFT
              | (long) widthOfColumn(columns.columnOfPlace[front]) << RowPage.OWN_FRONT_WIDTH_SHIFT;
        }
      } else {
        base = RowPage.TEXT_DICTIONARY | offsetsAt[column] | (long) offsetWidth[column] << RowPage.OFFSET_WIDTH_SHIFT
            | (long) different[column] << RowPage.DIFFERENT_SHIFT | (long) textsAt[column] << RowPage.TEXTS_SHIFT;
      }
    }
    target.set(LE.LONG, offset, base);
    target.set(LE.LONG, offset + Long.BYTES, where);
  }

  /**
   * Find a place behind the body for the texts of the packed columns, which a held page has written out.
   *
   * @param from where the body ends
   * @return where the texts end, {@code from} for a page without such columns
   */
  int placeTexts(final int from) {
    int next = from;
    if (bytesOfPacked != 0) {
      Arrays.fill(dictionaryWritten, 0, columns.columns, false);
      for (int column = 0; column < columns.columns; column++) {
        if (hasTexts(column)) {
          if (!isLetters(column)) {
            next += PackedTexts.NUMBERS_BYTES;
            writtenDistance[column] = mostDigits(column) + 1;
          }
          writtenAt[column] = next;
          next += different[column] * writtenDistance[column];
        }
      }
    }
    return next;
  }

  private boolean hasTexts(final int column) {
    return packedAs[column] != 0 && columns.classOfColumn[column] == ValueClass.TEXT;
  }

  private boolean isLetters(final int column) {
    return (packedAs[column] & RowPageLayout.TEXT_LETTERS) != 0;
  }

  /** The length of the longest text that a column of numbers can have, whatever stands in its words. */
  private int mostDigits(final int column) {
    final long base = baseOfColumn[column];
    final int width = packedWidth[column];
    final long most = width == Long.SIZE
        ? -1
        : (1L << width) - 1;
    final long divisor = divisorOfColumn[column];
    // A sum above the range of a number wraps around. Then the base or the sum has 19 digits, and no number above 0 has more.
    return Long.compareUnsigned(most, Long.divideUnsigned(Long.MAX_VALUE, divisor)) <= 0
        ? Math.max(WholeNumberText.length(base), WholeNumberText.length(base + most * divisor))
        : WholeNumberText.MOST_LENGTH;
  }

  /**
   * Write out the texts that the rows of a shape have in a place of a packed column, or all of the column if they stand in a
   * dictionary, which is done once for each page that {@link #open} has read. The place was found before ({@link #placeValues}). Two threads may do this at the same time: both write the same.
   *
   * @throws SirixIOException if a number is none
   */
  void writeTexts(final int shape, final int place) {
    final int column = columns.columnOfPlace[place];
    if (bytesOfPacked == 0 || column == RowColumns.NO_COLUMN || !hasTexts(column)) {
      return;
    }
    final boolean inDictionary = (packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0;
    if (inDictionary && dictionaryWritten[column]) {
      return;
    }
    final int distance = writtenDistance[column];
    final int count = inDictionary
        ? different[column]
        : rowsOfShape[shape];
    final int first = inDictionary
        ? 0
        : columns.firstValueOfPlace[place];
    final int bytes = count * distance;
    // On the side, because letters are written over what stands behind them.
    texts = ScratchBytes.withRoom(texts, bytes + Long.BYTES);
    if (isLetters(column)) {
      long bit = (bodyAt + textsAt[column] << 3) + (long) first * bitsOfText[column];
      for (int text = 0, to = 0; text < count; text++, to += distance, bit += bitsOfText[column]) {
        PackedLetters.write(memory, bodyAt + headAt[column], bit, packedWidth[column], texts, to);
      }
    } else {
      final long head = bodyAt + writtenAt[column] - PackedTexts.NUMBERS_BYTES;
      memory.set(LE.LONG, head, inDictionary
          ? numbersOf(column)
          : baseOfColumn[column]);
      memory.set(LE.LONG, head + Long.BYTES, divisorOfColumn[column]);
      if (inDictionary) {
        writeNumbers(column, bodyAt + textsAt[column] << 3, packedWidth[column], count, texts);
      } else {
        writeNumbers(column, (bodyAt << 3) + placeBit[place], placeStride[place], count, texts);
      }
    }
    MemorySegment.copy(texts, 0, memory, ValueLayout.JAVA_BYTE, bodyAt + writtenAt[column] + (long) first * distance, bytes);
    RowFormDiagnostics.textsWrittenOut(count);
    dictionaryWritten[column] = inDictionary; // last, so that a damaged one is refused each time
  }

  private void writeNumbers(final int column, final long firstBit, final int stride,
      final int count, final byte[] target) {
    final int width = packedWidth[column];
    final long base = baseOfColumn[column];
    final long divisor = divisorOfColumn[column];
    final long most = Long.divideUnsigned(divisor == 1
        ? -1
        : Long.MAX_VALUE, divisor);
    final int distance = writtenDistance[column];
    long bit = firstBit;
    int to = 0;
    for (int i = 0; i < count; i++, bit += stride, to += distance) {
      final long code = PackedTexts.bits(memory, bit, width);
      if (Long.compareUnsigned(code, most) > 0) {
        throw damage("a number is larger than a number can be");
      }
      final long number = PackedTexts.sum(base, code * divisor, pageKey);
      final int length = WholeNumberText.length(number);
      WholeNumberText.write(number, length, target, to);
      target[to + distance - 1] = (byte) length;
    }
  }

  private long numbersOf(final int column) {
    return PackedTexts.numbers(textsAt[column], different[column], packedWidth[column], baseSize[column],
        largestScale[column], scaleBits[column]);
  }

  private long firstOfWritten(final int place, final int column, final long field) {
    return (packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0
        ? PackedTexts.writtenDictionary(writtenAt[column], writtenDistance[column], different[column], !isLetters(column))
        : PackedTexts.fieldOfRows(field, columns.firstValueOfPlace[place]);
  }

  private long secondOfWritten(final int place, final int column, final long field) {
    return (packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0
        ? PackedTexts.inWrittenDictionary(field)
        : PackedTexts.writtenOfRows(writtenAt[column] + columns.firstValueOfPlace[place] * writtenDistance[column],
            writtenDistance[column], !isLetters(column));
  }

  private long firstOfPacked(final int place, final int column) {
    final boolean inDictionary = (packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0;
    if ((packedAs[column] & RowPageLayout.TEXT_LETTERS) != 0) {
      return PackedTexts.letters(textsAt[column], headAt[column], bitsOfText[column], inDictionary
          ? different[column]
          : columns.firstValueOfPlace[place], packedWidth[column]);
    }
    return inDictionary
        ? numbersOf(column)
        : baseOfColumn[column];
  }

  private long secondOfPacked(final int column, final long field) {
    if ((packedAs[column] & RowPageLayout.TEXT_LETTERS) != 0) {
      return PackedTexts.PACKED | PackedTexts.LETTERS | field
          | ((packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0
              ? PackedTexts.DICTIONARY
              : 0);
    }
    return (packedAs[column] & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0
        ? PackedTexts.PACKED | PackedTexts.DICTIONARY | field
        : columns.classOfColumn[column] == ValueClass.NUMBER_BYTES
            ? PackedTexts.decimal(field, largestScale[column], scaleBits[column])
            : PackedTexts.number(field, divisorOfColumn[column]);
  }

  private long field(final int place) {
    return placeBit[place] | (long) placeStride[place] << RowPage.VALUE_STRIDE_SHIFT
        | (long) widthOfColumn(columns.columnOfPlace[place]) << RowPage.VALUE_WIDTH_SHIFT;
  }

  /** Whether the texts of a place are packed, so that {@link #writePacked} gives them. */
  boolean isPacked(final int place) {
    return packedAs[columns.columnOfPlace[place]] != 0;
  }

  /**
   * Write the bytes of a value of a packed column.
   *
   * @param target gets them from index 0 on
   * @return how many
   */
  int writePacked(final int place, final int rank, final byte[] target) {
    final int column = columns.columnOfPlace[place];
    return PackedTexts.write(memory, bodyAt, firstOfPacked(place, column), secondOfPacked(column, field(place)), rank,
        columns.classOfColumn[column] == ValueClass.NUMBER_BYTES, target, pageKey);
  }

  /** The node key of a link of the root of a row, or {@link RowRecords#NO_LINK}. */
  long link(final int lane, final int row) {
    final long code = laneCode(lane, row);
    if (code == nullCode[lane]) {
      return RowRecords.NO_LINK;
    }
    return code == outlierCode[lane]
        ? firstKey + slotOfRow[row] + outlier(lane, row)
        : target(lane, row, code);
  }

  /** Where a code leads that is no mark. */
  private long target(final int lane, final int row, final long code) {
    // The codes in front of the first target: the larger mark, and there is none before 0.
    final int marks = Math.max(nullCode[lane], outlierCode[lane]) + 1;
    final long target = laneBase[lane] + code - marks;
    return relative[lane]
        ? firstKey + slotOfRow[row] + target
        : target;
  }

  private long outlier(final int lane, final int row) {
    int low = 0;
    int high = outliers[lane] - 1;
    while (low < high) {
      final int middle = low + high >>> 1;
      if (outlierRow(lane, middle) < row) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return outlierValue(lane, low);
  }

  private long outlierValue(final int lane, final int index) {
    return signed(outliersAt[lane] + outliers[lane] * Short.BYTES + index * outlierSize[lane], outlierSize[lane]);
  }

  private void requireKey(final long target) {
    RowFormDiagnostics.linkChecked();
    if (target < 0) {
      throw damage("a link leads to node key " + target);
    }
  }

  /** The previous (0) or the last-modified (1) revision of a row that is not one of removed markers. */
  int revision(final int which, final int row) {
    final int lane = LINK_LANES + which;
    final long code = laneCode(lane, row);
    final long revision = revisionsAt[lane] == 0
        ? laneBase[lane] + code
        : signed(revisionsAt[lane] + (int) code * revisionSize[lane], revisionSize[lane]);
    if (revision != (int) revision) {
      throw damage("a row has revision " + revision);
    }
    return (int) revision;
  }

  /** A value of a number column. */
  long number(final int place, final int rank) {
    final int column = columns.columnOfPlace[place];
    final long code = bitsAt(placeBit[place] + (long) rank * placeStride[place], widthOfColumn(column));
    if (Long.compareUnsigned(code, largestCode[column]) > 0) {
      throw damage("a number is larger than a number can be");
    }
    final long number = baseOfColumn[column] + code * divisorOfColumn[column];
    final int valueClass = columns.classOfColumn[column];
    final boolean possible = switch (valueClass) {
      case ValueClass.INTEGER -> number == (int) number;
      case ValueClass.BOOLEAN -> number >>> 1 == 0;
      case ValueClass.LONG, ValueClass.DOUBLE -> true;
      default -> TimestampText.isTime(number, valueClass);
    };
    if (!possible) {
      throw damage("the number " + number + " is not one of class " + valueClass);
    }
    return number;
  }

  /** Find a value of a text column that is not packed: {@link #textAt} and {@link #textLength}. */
  void findText(final int place, final int rank) {
    final int column = columns.columnOfPlace[place];
    final long row = (long) rank * placeStride[place];
    final int code = (int) bitsAt(placeBit[place] + row, widthOfColumn(column));
    if (!hasOwnTexts(column)) {
      if (code >= different[column]) {
        throw damage("a value names text " + code + " of " + different[column]);
      }
      final int start = (int) value(offsetsAt[column], offsetWidth[column], code);
      textAt = textsAt[column] + start;
      textLength = (int) value(offsetsAt[column], offsetWidth[column], code + 1) - start;
      return;
    }
    final long group = bitsAt(startBit[place] + row, startWidth);
    // The text in front in the same group ends where this one starts.
    final int front = ownInFront[place];
    final long start = front == NO_PLACE
        ? group
        : group + bitsAt(placeBit[front] + row, widthOfColumn(columns.columnOfPlace[front]));
    final long textEnd = group + code;
    if (start > textEnd || textEnd > ownBytes) {
      throw damage("a text leaves the texts of its row");
    }
    textAt = ownAt + (int) start;
    textLength = (int) (textEnd - start);
  }
}
