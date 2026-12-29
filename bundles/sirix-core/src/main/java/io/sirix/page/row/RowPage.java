package io.sirix.page.row;

import io.sirix.exception.SirixIOException;
import io.sirix.node.LE;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * A row page that can be read (FMT-272): the bodies of one or more fragments as they are stored, and a
 * small table that says where to look, all in one frame of page memory. Nothing in the table belongs to
 * a single record.
 *
 * <pre>
 * bodies     each from a multiple of 64 on
 * blocks     64 bytes for every 32 or 64 slots, see {@link #run}
 * lanes      128 bytes for each fragment
 * shapes     16 bytes for each shape that a row on the page has, and one more that ends the values
 * values     16 bytes for each value of these shapes
 * runs       8 bytes for each row that starts in a block with more than five
 * </pre>
 *
 * A <em>run</em> is what the page has of a row: all of its slots, or those that no newer fragment says
 * something of. A reader takes no lock and allocates nothing, but the text it asks for. The page must
 * not be closed while somebody reads it; the guard of the page that holds it sees to that.
 */
public final class RowPage {

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  // A run, one long. The highest bit is always set, so 0 is no run.
  static final long RUN_PRESENT = Long.MIN_VALUE;
  static final int RUN_ROW_SLOT_SHIFT = 0;
  static final int RUN_LAST_SHIFT = 10;
  static final int RUN_SHAPE_SHIFT = 20;
  static final int RUN_RANK_SHIFT = 30;
  static final int RUN_ROW_SHIFT = 40;
  static final int RUN_FIRST_SHIFT = 50;
  static final int TEN_BITS = 0x3FF;

  // A block: where rows start, which is its first long, where its runs are if they are not here, the run in front, five runs.
  static final int BLOCK_BYTES = 64;
  static final int BLOCK_ELSEWHERE = 8;
  static final int BLOCK_RUNS = 16;
  static final int RUNS_IN_BLOCK = 5;

  // A shape: two longs, the first with the entries and the values, the second with the lanes and the body.
  static final int SHAPE_BYTES = 16;

  // A lane: its base and one long.
  static final int LANE_BYTES = 16;
  static final int LANES_BYTES = 128;
  static final int LANE_STRIDE_SHIFT = 21;
  static final int LANE_WIDTH_SHIFT = 27;
  static final int LANE_MARKS_SHIFT = 33;
  static final long LANE_NULL = 1L << 35;
  static final long LANE_OUTLIERS = 1L << 36;
  static final long LANE_RELATIVE = 1L << 37;
  static final long LANE_DICTIONARY = 1L << 38;
  static final int LANE_SIZE_SHIFT = 39;
  static final int LANE_LIST_SHIFT = 41;
  /** Where the three links end: the listed values as place, count and size, then the body and its bytes. */
  static final int LANES_LISTED = 48;
  static final int LISTED_COUNT_SHIFT = 18;
  static final int LISTED_SIZE_SHIFT = 32;
  static final int LANES_REVISIONS = 64;
  static final int LANES_BODY = 96;
  static final int LANES_BODY_BYTES = 100;
  /** Where the texts end that the page has behind the body, or the body if it has none. */
  static final int LANES_TEXTS_END = 104;

  static final int SIX_BITS = 0x3F;
  static final int SEVEN_BITS = 0x7F;
  static final int BIT_MASK = 0x1F_FFFF;
  static final int PLACE_MASK = 0x3_FFFF;

  // A value: two longs, of which the second says for every class where the values are.
  static final int VALUE_BYTES = 16;
  static final int VALUE_STRIDE_SHIFT = 21;
  static final int VALUE_WIDTH_SHIFT = 28;
  static final int VALUE_DIVISOR_SHIFT = 35;
  static final int OWN_START_WIDTH_SHIFT = 35;
  static final int OWN_FRONT_BACK_SHIFT = 40;
  static final int OWN_FRONT_WIDTH_SHIFT = 46;
  static final int FIVE_BITS = 0x1F;
  // The first long of a text: its dictionary, or the texts of the rows.
  static final long TEXT_DICTIONARY = Long.MIN_VALUE;
  static final int OFFSET_WIDTH_SHIFT = 18;
  static final int DIFFERENT_SHIFT = 23;
  static final int TEXTS_SHIFT = 33;
  static final int OWN_BYTES_SHIFT = 18;
  static final int OWN_START_BACK_SHIFT = 36;

  /** A reference to a value: value class, body, value record and row in one long. */
  private static final int REFERENCE_VALUE_SHIFT = 10;
  private static final int REFERENCE_BODY_SHIFT = 32;
  private static final int REFERENCE_CLASS_SHIFT = 52;
  static final int BODY_ALIGNMENT_SHIFT = 6;
  static final int VALUE_ALIGNMENT_SHIFT = 4;
  /** So large may a frame be, for the references. */
  static final int MAX_FRAME_BYTES = 1 << 26;

  // A move to a record of another page loads this object from memory. What it reads comes last of each type and the
  // object has no field that follows from others, so that these fields seldom stand on two cache lines.
  private final int usedBytes;
  private final int fragments;
  private final int shapes;
  private final int slots;
  private final long firstKey;
  private final int blocksAt;
  private final int blockShift;
  /** The bits of a slot that say where it is in its block. */
  private final int slotsOfBlock;
  private final int shapesAt;
  /** What the page owns, to read it. */
  private final MemorySegment frame;
  private final long[] entries;
  private final ShapeTable table;
  private final MemorySegment owned;

  /**
   * @param frame has the bodies and the table; the page owns it from here on
   * @param slots how many slots its runs have
   */
  RowPage(final MemorySegment frame, final int usedBytes, final long pageKey, final ShapeTable table,
      final int blocksAt, final int blockShift, final int fragments, final int shapesAt, final int shapes,
      final int slots) {
    this.owned = frame;
    this.frame = RowFrames.toRead(frame);
    this.usedBytes = usedBytes;
    this.firstKey = pageKey << Integer.numberOfTrailingZeros(RowRecords.SLOTS);
    this.table = table;
    this.entries = table.entries();
    this.blocksAt = blocksAt;
    this.blockShift = blockShift;
    this.slotsOfBlock = (1 << blockShift) - 1;
    this.fragments = fragments;
    this.shapesAt = shapesAt;
    this.shapes = shapes;
    this.slots = slots;
  }

  /** The bytes of page memory that this page holds. */
  public long frameBytes() {
    return frame.byteSize();
  }

  /** The bytes of the bodies and the table. */
  public int usedBytes() {
    return usedBytes;
  }

  /** The bytes of the table alone. */
  public int tableBytes() {
    return usedBytes - blocksAt;
  }

  /** Give the page memory back. Nobody may read the page any more. */
  public void close() {
    RowFrames.release(owned);
  }

  /** The page key. */
  public long pageKey() {
    return firstKey >> Integer.numberOfTrailingZeros(RowRecords.SLOTS);
  }

  /** The node key of slot 0. */
  long firstKey() {
    return firstKey;
  }

  long[] entries() {
    return entries;
  }

  /** The shape table that the page was opened with. */
  public ShapeTable shapes() {
    return table;
  }

  MemorySegment frame() {
    return frame;
  }

  /** How many bodies the page has. */
  public int fragments() {
    return fragments;
  }

  /** The bytes of a body. */
  public int bodyBytes(final int fragment) {
    return frame.get(LE.INT, lanesOf(fragment) + (long) LANES_BODY_BYTES);
  }

  /** Copy a body as it is stored to the front of an array. */
  public void copyBody(final int fragment, final byte[] target) {
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, frame.get(LE.INT, lanesOf(fragment) + (long) LANES_BODY), target, 0,
        bodyBytes(fragment));
  }

  /** The body whose row covers a slot, or -1. */
  public int fragmentOf(final int slot) {
    final long run = run(slot);
    return run < 0
        ? ((int) word(shapeAt(shape(run)) + (long) Long.BYTES) - lanesOf(0)) / LANES_BYTES
        : -1;
  }

  int lanesOf(final int fragment) {
    return lanesBehind(blocksAt, blockShift) + fragment * LANES_BYTES;
  }

  /** Where the lanes start that follow the blocks. */
  static int lanesBehind(final int blocksAt, final int blockShift) {
    return blocksAt + (RowRecords.SLOTS >>> blockShift) * BLOCK_BYTES;
  }

  int usedShapes() {
    return shapes;
  }

  int shapeAt(final int shape) {
    return shapesAt + shape * SHAPE_BYTES;
  }

  /** How many slots a row covers, removed markers included. */
  public int coveredSlots() {
    return slots;
  }

  long word(final long at) {
    return frame.get(LE.LONG, at);
  }

  /**
   * The run that covers a slot. The block of the slot says where rows start in it and has the run that
   * reaches into it and the first five that start there, so one block of 64 bytes is enough; if more
   * start there, all of them stand elsewhere, one behind the other.
   *
   * @return the run, which is negative, or a number that is not when no row covers the slot
   */
  long run(final int slot) {
    final long block = blocksAt + (long) (slot >>> blockShift) * BLOCK_BYTES;
    // Bits behind the slot are shifted out. A shift takes its count modulo 64, and so does a block.
    final int upToSlot = Long.bitCount(word(block) << ~slotInBlock(slot));
    final long elsewhere = word(block + BLOCK_ELSEWHERE);
    final long run = word((elsewhere == 0
        ? block + BLOCK_RUNS
        : elsewhere) + (long) upToSlot * Long.BYTES);
    return slot <= ((int) (run >>> RUN_LAST_SHIFT) & TEN_BITS)
        ? run
        : 0;
  }

  private int slotInBlock(final int slot) {
    return slot & slotsOfBlock;
  }

  /** Whether a row covers a slot, be it one of removed markers. */
  public boolean covers(final int slot) {
    return run(slot) < 0;
  }

  static int rowSlot(final long run) {
    return (int) run & TEN_BITS;
  }

  static int first(final long run) {
    return (int) (run >>> RUN_FIRST_SHIFT) & TEN_BITS;
  }

  static int last(final long run) {
    return (int) (run >>> RUN_LAST_SHIFT) & TEN_BITS;
  }

  static boolean isOfOneShape(final long run, final long other) {
    return ((run ^ other) & (long) TEN_BITS << RUN_SHAPE_SHIFT) == 0;
  }

  static int shape(final long run) {
    return (int) (run >>> RUN_SHAPE_SHIFT) & TEN_BITS;
  }

  static int rank(final long run) {
    return (int) (run >>> RUN_RANK_SHIFT) & TEN_BITS;
  }

  static int row(final long run) {
    return (int) (run >>> RUN_ROW_SHIFT) & TEN_BITS;
  }

  /**
   * Add the slots that rows cover to a bitmap.
   *
   * @param bitmap 16 words
   */
  public void addCoveredTo(final long[] bitmap) {
    for (int slot = 0; slot < RowRecords.SLOTS;) {
      final long run = run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      for (final int last = last(run); slot <= last; slot++) {
        bitmap[slot >>> 6] |= 1L << slot;
      }
    }
  }

  /** The record kind of a slot, 0 when no row covers it. */
  public int kind(final int slot) {
    final long run = run(slot);
    return run < 0
        ? ShapeEntry.kind(entries[entry(run, slot)])
        : 0;
  }

  /** Whether the value of a covered slot is in its overflow page. */
  public boolean hasOverflowValue(final int slot) {
    final long run = run(slot);
    return run < 0 && ValueClass.isOverflow(ShapeEntry.valueClass(entries[entry(run, slot)]));
  }

  private int entry(final long run, final int slot) {
    return (int) word(shapeAt(shape(run))) + (slot - rowSlot(run)) * ShapeEntry.LONGS;
  }

  private long bits(final long body, final long bit, final int width) {
    return word(body + (bit >>> 3)) >>> (bit & 7) & (1L << width) - 1;
  }

  private long signed(final long at, final int bytes) {
    final int free = Long.SIZE - bytes * Byte.SIZE;
    return word(at) << free >> free;
  }

  /**
   * A link of the root of a row.
   *
   * @param lanes where the lanes of the fragment are
   * @param root the node key of the root
   * @return the node key, or {@link RowRecords#NO_LINK}
   */
  long rootLink(final int lanes, final long body, final int link, final int row, final long root) {
    final long at = lanes + (long) link * LANE_BYTES;
    final long lane = word(at + Long.BYTES);
    final long code = bits(body, (lane & BIT_MASK) + (long) row * ((int) (lane >>> LANE_STRIDE_SHIFT) & SIX_BITS),
        (int) (lane >>> LANE_WIDTH_SHIFT) & SIX_BITS);
    final int marks = (int) (lane >>> LANE_MARKS_SHIFT) & 3;
    if (code < marks) {
      if ((lane & LANE_NULL) != 0 && code == 0) {
        return RowRecords.NO_LINK;
      }
      return requireKey(root + outlier(body, lane, row));
    }
    final long target = word(at) + code - marks;
    return requireKey((lane & LANE_RELATIVE) != 0
        ? root + target
        : target);
  }

  private long outlier(final long body, final long lane, final int row) {
    final long list = body + ((lane >>> LANE_LIST_SHIFT) & PLACE_MASK);
    final int count = frame.get(LE.CHAR, list);
    final long rows = list + Short.BYTES;
    int low = 0;
    int high = count - 1;
    while (low < high) {
      final int middle = low + high >>> 1;
      if (frame.get(LE.CHAR, rows + middle * (long) Short.BYTES) < row) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    final int bytes = 1 << ((int) (lane >>> LANE_SIZE_SHIFT) & 3);
    return signed(rows + count * (long) Short.BYTES + low * (long) bytes, bytes);
  }

  /** The previous (0) or the last-modified (1) revision of a row that is not one of removed markers. */
  int revision(final int lanes, final long body, final int which, final int row) {
    final long at = lanes + LANES_REVISIONS + (long) which * LANE_BYTES;
    final long lane = word(at + Long.BYTES);
    final long code = bits(body, (lane & BIT_MASK) + (long) row * ((int) (lane >>> LANE_STRIDE_SHIFT) & SIX_BITS),
        (int) (lane >>> LANE_WIDTH_SHIFT) & SIX_BITS);
    final int bytes = 1 << ((int) (lane >>> LANE_SIZE_SHIFT) & 3);
    final long revision = (lane & LANE_DICTIONARY) == 0
        ? word(at) + code
        : signed(body + ((lane >>> LANE_LIST_SHIFT) & PLACE_MASK) + code * bytes, bytes);
    if (revision != (int) revision) {
      throw damage("a row has revision " + revision);
    }
    return (int) revision;
  }

  /** The listed value of a record: {@code what} is a link or a count, as FMT-262 numbers them. */
  long listed(final int lanes, final long body, final int slot, final int what) {
    final long list = word(lanes + LANES_LISTED);
    final long keys = body + (list & PLACE_MASK);
    final int count = (int) (list >>> LISTED_COUNT_SHIFT) & RowPageLayout.LISTED_COUNT_MASK;
    final int key = slot << RowPageLayout.LISTED_SLOT_SHIFT | what;
    int low = 0;
    int high = count - 1;
    while (low < high) {
      final int middle = low + high >>> 1;
      if (frame.get(LE.CHAR, keys + middle * (long) Short.BYTES) < key) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    final int bytes = 1 << ((int) (list >>> LISTED_SIZE_SHIFT) & 3);
    return signed(keys + count * (long) Short.BYTES + low * (long) bytes, bytes);
  }

  long requireKey(final long target) {
    if (target < 0) {
      throw damage("a link leads to node key " + target);
    }
    return target;
  }

  SirixIOException damage(final String what) {
    return damage(pageKey(), what);
  }

  static SirixIOException damage(final long pageKey, final String what) {
    return new SirixIOException("Damaged row page " + pageKey + ": " + what);
  }

  static long reference(final int valueClass, final int valueAt, final int body, final int rank) {
    return rank | (long) valueClass << REFERENCE_CLASS_SHIFT | (long) (valueAt >>> VALUE_ALIGNMENT_SHIFT) << REFERENCE_VALUE_SHIFT
        | (long) (body >>> BODY_ALIGNMENT_SHIFT) << REFERENCE_BODY_SHIFT;
  }

  static long valueOf(final long reference) {
    return (reference >>> REFERENCE_VALUE_SHIFT & (1L << REFERENCE_BODY_SHIFT - REFERENCE_VALUE_SHIFT) - 1) << VALUE_ALIGNMENT_SHIFT;
  }

  static long bodyOf(final long reference) {
    return (reference >>> REFERENCE_BODY_SHIFT & (1L << REFERENCE_CLASS_SHIFT - REFERENCE_BODY_SHIFT) - 1) << BODY_ALIGNMENT_SHIFT;
  }

  private static int rankOf(final long reference) {
    return (int) reference & TEN_BITS;
  }

  static int classOf(final long reference) {
    return (int) (reference >>> REFERENCE_CLASS_SHIFT);
  }

  /**
   * A value of a number column.
   *
   * @param reference from {@link RowRecord#valueReference()}
   */
  long number(final long reference) {
    final int valueClass = classOf(reference);
    final long at = valueOf(reference);
    final long body = bodyOf(reference);
    final long where = word(at + Long.BYTES);
    final int width = (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS;
    final long bit = (where & BIT_MASK) + (long) rankOf(reference) * ((int) (where >>> VALUE_STRIDE_SHIFT) & SEVEN_BITS);
    // A value of 64 bits starts at a whole byte, every other has at most 56.
    long code = word(body + (bit >>> 3)) >>> (bit & 7) & ((1L << width) - 1 | -(long) (width >>> 6));
    final long divisor = where >>> VALUE_DIVISOR_SHIFT;
    if (divisor != 0) {
      if (Long.compareUnsigned(code, Long.MAX_VALUE / divisor) > 0) {
        throw damage("a number is larger than a number can be");
      }
      code *= divisor;
    }
    final long number = word(at) + code;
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

  /** The bytes of a body and of the texts that the page has behind it. */
  int heldBytes(final int fragment) {
    return frame.get(LE.INT, lanesOf(fragment) + (long) LANES_TEXTS_END);
  }

  /**
   * Find a value of a text column: its place in the frame, and in the high 32 bits its length, or
   * {@link PackedTexts#PACKED} for a number that the page has only as a number.
   */
  private long findText(final long reference) {
    final long at = valueOf(reference);
    final long body = bodyOf(reference);
    final int rank = rankOf(reference);
    final long texts = word(at);
    final long where = word(at + Long.BYTES);
    if (where < 0) {
      return PackedTexts.find(frame, body, texts, where, rank, pageKey());
    }
    final long bit = (where & BIT_MASK) + (long) rank * ((int) (where >>> VALUE_STRIDE_SHIFT) & SEVEN_BITS);
    final long code = bits(body, bit, (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS);
    if (texts < 0) {
      final long different = texts >>> DIFFERENT_SHIFT & TEN_BITS;
      if (code >= different) {
        throw damage("a value names text " + code + " of " + different);
      }
      final int width = (int) (texts >>> OFFSET_WIDTH_SHIFT) & FIVE_BITS;
      final long offset = ((texts & PLACE_MASK) << 3) + code * width;
      final long start = bits(body, offset, width);
      return body + (texts >>> TEXTS_SHIFT & PLACE_MASK) + start | bits(body, offset + width, width) - start << 32;
    }
    final long group = bits(body, bit - (texts >>> OWN_START_BACK_SHIFT & SIX_BITS),
        (int) (where >>> OWN_START_WIDTH_SHIFT) & FIVE_BITS);
    // The text in front in the same group ends where this one starts; its width is 0 when there is none.
    final long start = group + bits(body, bit - (where >>> OWN_FRONT_BACK_SHIFT & SIX_BITS),
        (int) (where >>> OWN_FRONT_WIDTH_SHIFT) & FIVE_BITS);
    final long end = group + code;
    if (start > end || end > (texts >>> OWN_BYTES_SHIFT & PLACE_MASK)) {
      throw damage("a text leaves the texts of its row");
    }
    return body + (texts & PLACE_MASK) + start | end - start << 32;
  }

  /**
   * The text of a record, as the bytes that were stored.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a text
   */
  public byte[] text(final long reference) {
    final int valueClass = classOf(reference);
    if (valueClass != ValueClass.TEXT) {
      final byte[] text = new byte[TimestampText.length(valueClass)];
      TimestampText.write(number(reference), valueClass, text, 0);
      return text;
    }
    return textAt(findText(reference));
  }

  byte[] textAt(final long found) {
    final byte[] text = new byte[(int) (found >>> 32)];
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, (int) found, text, 0, text.length);
    return text;
  }

  /**
   * Write the text of a record into an array.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a text
   * @return its length, or -1 - length when {@code target} has fewer bytes, and then nothing is written
   */
  public int copyText(final long reference, final byte[] target) {
    final int valueClass = classOf(reference);
    if (valueClass != ValueClass.TEXT) {
      final int length = TimestampText.length(valueClass);
      return length > target.length
          ? -1 - length
          : TimestampText.write(number(reference), valueClass, target, 0);
    }
    return copyTextAt(findText(reference), target);
  }

  int copyTextAt(final long found, final byte[] target) {
    final int length = (int) (found >>> 32);
    if (length > target.length) {
      return -1 - length;
    }
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, (int) found, target, 0, length);
    return length;
  }

  /** Whether the text of a record is this one. Nothing is allocated unless it is a time of this length. */
  public boolean isText(final long reference, final byte[] expected) {
    final int valueClass = classOf(reference);
    if (valueClass != ValueClass.TEXT) {
      return TimestampText.length(valueClass) == expected.length && Arrays.equals(text(reference), expected);
    }
    return isTextAt(findText(reference), expected);
  }

  boolean isTextAt(final long found, final byte[] expected) {
    return (int) (found >>> 32) == expected.length && hasBytes((int) found, expected);
  }

  /** Whether these bytes stand at a place of the frame. Eight are compared at a time, the last ones twice. */
  private boolean hasBytes(final long at, final byte[] expected) {
    if (expected.length >>> 3 == 0) {
      for (int i = 0; i < expected.length; i++) {
        if (frame.get(ValueLayout.JAVA_BYTE, at + i) != expected[i]) {
          return false;
        }
      }
      return true;
    }
    int from = 0;
    for (int words = expected.length - 1 >>> 3; words != 0; words--, from += Long.BYTES) {
      if (word(at + from) != (long) LONG.get(expected, from)) {
        return false;
      }
    }
    final int last = expected.length - Long.BYTES;
    return word(at + last) == (long) LONG.get(expected, last);
  }

  /**
   * The number of a record, of the type it was stored with.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a number
   */
  public Number numberValue(final long reference) {
    return switch (classOf(reference)) {
      case ValueClass.INTEGER -> (int) number(reference);
      case ValueClass.LONG -> number(reference);
      case ValueClass.DOUBLE -> Double.longBitsToDouble(number(reference));
      default -> bytesNumber(reference);
    };
  }

  /** A number that is stored as its tag and its bytes. */
  private Number bytesNumber(final long reference) {
    final long found = findText(reference);
    if (found == PackedTexts.PACKED) {
      final long at = valueOf(reference);
      return PackedTexts.decimalNumber(frame, bodyOf(reference), word(at), word(at + Long.BYTES), rankOf(reference),
          pageKey());
    }
    final int length = (int) (found >>> 32);
    if (!RowRecords.isNumberOfBytes(frame, (int) found, length)) {
      throw damage(RowRecords.NOT_ONE_NUMBER);
    }
    return NodeKind.deserializeNumber(new MemorySegmentBytesIn(frame.asSlice((int) found, length)));
  }

  /**
   * Put the number of a record into an array if it is an {@code int} or a {@code long}.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a number
   * @return a constant of {@link PrimitiveNumberValue}
   */
  public byte readPrimitive(final long reference, final long[] target, final int index) {
    final int valueClass = classOf(reference);
    if (valueClass != ValueClass.INTEGER && valueClass != ValueClass.LONG) {
      return PrimitiveNumberValue.NONE;
    }
    target[index] = number(reference);
    return valueClass == ValueClass.INTEGER
        ? PrimitiveNumberValue.INT
        : PrimitiveNumberValue.LONG;
  }
}
