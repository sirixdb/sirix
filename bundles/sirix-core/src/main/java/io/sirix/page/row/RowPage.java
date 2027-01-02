package io.sirix.page.row;

import it.unimi.dsi.fastutil.longs.LongList;
import io.sirix.exception.SirixIOException;
import io.sirix.node.LE;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.page.KeyValueLeafPage;
import org.jspecify.annotations.Nullable;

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
 * hashes     8 bytes for each shape, on a page with node hashes
 * labels     on a page with labels: 8 bytes for each shape, 32 for each fragment, 4 for each record of each shape
 * </pre>
 *
 * A <em>run</em> is what the page has of a row: all of its slots, or those that no newer fragment says
 * something of. A reader takes no lock and allocates nothing, but the text it asks for. The page must
 * not be closed while somebody reads it; the guard of the page that holds it sees to that.
 */
public final class RowPage {

  // A run, one long. The highest bit is always set, so 0 is no run.
  static final long RUN_PRESENT = Long.MIN_VALUE;
  static final int RUN_ROW_SLOT_SHIFT = 0;
  static final int RUN_LAST_SHIFT = 10;
  static final int RUN_SHAPE_SHIFT = 20;
  static final int RUN_RANK_SHIFT = 30;
  static final int RUN_ROW_SHIFT = 40;
  static final int RUN_FIRST_SHIFT = 50;
  static final int TEN_BITS = 0x3FF;
  /**
   * How many of the runs behind this one are the same but for their place: the same shape, the next row, as many slots.
   * It is a lower bound, for there is room for seven only.
   */
  static final int RUN_REPEATS_SHIFT = 60;
  static final int THREE_BITS = 7;

  // A block: where rows start, which is its first long, where its runs are if they are not here, the run in front, five runs.
  static final int BLOCK_BYTES = 64;
  static final int BLOCK_ELSEWHERE = 8;
  static final int BLOCK_RUNS = 16;
  static final int RUNS_IN_BLOCK = 5;

  // A shape: two longs, the first with the entries and the values, the second with the lanes and the body.
  static final int SHAPE_BYTES = 16;
  /** Says that the shapes of the page are those of its body in the same order, so that no list of them is needed. */
  private static final int NUMBER_OF_SHAPE = (1 << Byte.SIZE * RowPageLayout.SHAPE_NUMBER_BYTES) - 1;
  static final int SHAPES_AS_IN_BODY = 0;
  /** Every stored hash of the page is 0. */
  static final int NO_HASHES = 0;

  /** What a copy of a record has for its label until it is asked for it; it then asks {@link #labelOfCopy}. */
  @SuppressWarnings("java:S2386") // it has no element that could change
  public static final byte[] LABEL_OF_COPY = new byte[0];

  /** No record of the page has a label. */
  static final int NO_LABELS = 0;

  // The labels of a fragment (FMT-262), eight ints. The places are from the body on.
  static final int LABELS_BYTES = 32;
  static final int LABELS_STEP = 0;
  /** The bits of a prefix, of a last division and of an offset, a byte each. */
  static final int LABELS_WIDTHS = 4;
  static final int LABELS_BASE = 8;
  static final int LABELS_DIVISOR = 12;
  static final int LABELS_WORDS = 16;
  static final int LABELS_OFFSETS = 20;
  static final int LABELS_PREFIXES = 24;
  static final int LABELS_BODY = 28;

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
  static final String TEXT_LEAVES_ITS_ROW = "a text leaves the texts of its row";

  /** A reference to a value: value class, body, value record and row in one long. */
  private static final int REFERENCE_VALUE_SHIFT = 10;
  private static final int REFERENCE_BODY_SHIFT = 32;
  private static final int REFERENCE_CLASS_SHIFT = 52;
  static final int BODY_ALIGNMENT_SHIFT = 6;
  static final int VALUE_ALIGNMENT_SHIFT = 4;
  /** So large may a frame be, for the references. */
  static final int MAX_FRAME_BYTES = 1 << 26;

  /** So long is a text that is copied by loads. A longer one takes fewer instructions with the copy of the platform. */
  private static final int SHORT_TEXT = 24;
  /** In {@link #nextValue()}, over the number of a value in its shape. */
  static final int SHIFT_OF_SHAPE = Integer.numberOfTrailingZeros(RowRecords.SLOTS);
  static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  // A move to a record of another page loads this object from memory. What it reads comes last of each type and the
  // object has no field that follows from others, so that these fields seldom stand on two cache lines.
  // The fields without an access modifier are read by RowRecord#moveToRow, which has to be one piece.
  private final int usedBytes;
  private final int fragments;
  private final int shapes;
  private final int sourcesAt;
  /** Where the frame has for each shape what {@link RowPageDirectory#placeOfHashes} says, or {@link #NO_HASHES}. */
  private final int hashesAt;
  /**
   * Where the frame has for each shape the steps of its records ({@link RowLabels}), and in the high half the labels of its
   * fragment; 0 for a fragment without labels. Or {@link #NO_LABELS}.
   */
  private final int labelsAt;
  private final int slots;
  final long firstKey;
  final int blocksAt;
  final int blockShift;
  final int shapesAt;
  private boolean closed;
  /** What the page owns, to read it. */
  final MemorySegment frame;
  final long[] entries;
  private final ShapeTable table;
  private final MemorySegment owned;
  /** Whether the places of the values are in the table (FMT-272, rule 3). Who sees this sees them. */
  private volatile boolean valuesWritten;
  /**
   * The first value whose place is not written: its shape, and in the low bits its number in the shape. Who sees it sees the
   * places before it. A thread may set it back, which only repeats work, so it is read once for a decision.
   */
  private volatile int nextValue;
  /** Whether a scan has come to the page. It decides what is done and not what is answered, so it may be lost. */
  private boolean scanned;
  /** Whether a scan has found that the page is one body with all rows live, which does not change. It may be lost as well. */
  private boolean whole;
  private boolean hasNoBlocks;

  /**
   * @param frame has the bodies and the table; the page owns it from here on
   * @param entries has the shapes of the page, at the places that the frame says
   * @param sourcesAt where the frame has for each shape which one of its body it is, or {@link #SHAPES_AS_IN_BODY}
   * @param hashesAt where the frame has for each shape its hashes, or {@link #NO_HASHES}
   * @param labelsAt where the frame has for each shape its labels, or {@link #NO_LABELS}
   * @param slots how many slots its runs have
   */
  // Sonar S107: the operands of a hot path are passed one by one so that they stay in registers. An
  // operand object would cost a load at every use.
  @SuppressWarnings("java:S107")
  RowPage(final MemorySegment frame, final int usedBytes, final long pageKey, final ShapeTable table,
      final long[] entries, final int blocksAt, final int blockShift, final int fragments, final int shapesAt,
      final int shapes, final int sourcesAt, final int hashesAt, final int labelsAt, final int slots) {
    this.owned = frame;
    this.frame = RowFrames.toRead(frame);
    this.usedBytes = usedBytes;
    this.firstKey = pageKey << Integer.numberOfTrailingZeros(RowRecords.SLOTS);
    this.table = table;
    this.entries = entries;
    this.blocksAt = blocksAt;
    this.blockShift = blockShift;
    this.fragments = fragments;
    this.shapesAt = shapesAt;
    this.shapes = shapes;
    this.sourcesAt = sourcesAt;
    this.hashesAt = hashesAt;
    this.labelsAt = labelsAt;
    this.slots = slots;
  }

  /** The page is for one scan and never has the blocks of a slot, see {@link RowPageOpener#openForScan}. */
  void leaveOutBlocks() {
    hasNoBlocks = true;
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

  /** Give the page memory back. Nobody may read the page any more; a copy of a record that does is told so. */
  public void close() {
    closed = true;
    VarHandle.fullFence(); // whoever reads what the next owner of the memory writes sees the line above as well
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

  /** Whether a node key belongs to one of the slots of this page. */
  public boolean isPageOf(final long nodeKey) {
    return (nodeKey & -RowRecords.SLOTS) == firstKey;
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

  /** Where a body starts in the {@link #frame}. */
  int bodyAt(final int fragment) {
    return frame.get(LE.INT, lanesOf(fragment) + (long) LANES_BODY);
  }

  /** Copy a body as it is stored to the front of an array. */
  public void copyBody(final int fragment, final byte[] target) {
    MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, bodyAt(fragment), target, 0, bodyBytes(fragment));
  }

  /** The body whose row covers a slot, or -1. */
  public int fragmentOf(final int slot) {
    final long run = run(slot);
    return run < 0
        ? fragmentOfShape(shape(run))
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

  /** The fragment whose body has the rows of a shape. */
  int fragmentOfShape(final int shape) {
    return ((int) word(shapeAt(shape) + (long) Long.BYTES) - lanesOf(0)) / LANES_BYTES;
  }

  /** Which shape of its body a shape of the page is. A merge leaves out those without a live row. */
  int shapeInBody(final int shape) {
    return sourcesAt == SHAPES_AS_IN_BODY
        ? shape
        : frame.get(LE.CHAR, sourcesAt + (long) shape * Character.BYTES);
  }

  /** Whether the page has one body whose codes name the shapes of the page: a merge can have given them other numbers. */
  boolean hasShapesAsInBody() {
    return sourcesAt == SHAPES_AS_IN_BODY;
  }

  /** The number of a shape in the shape table. The frame has something behind each body, so four bytes can be read. */
  int shapeNumber(final int shape) {
    return frame.get(LE.INT, bodyOfShape(shape) + RowPageLayout.HEADER_BYTES
        + (long) shapeInBody(shape) * RowPageLayout.SHAPE_NUMBER_BYTES) & NUMBER_OF_SHAPE;
  }

  /** Where the page has the body with the rows of a shape. */
  int bodyOfShape(final int shape) {
    return (int) (word(shapeAt(shape) + (long) Long.BYTES) >>> 32);
  }

  /** Where the places of the values of a shape are. */
  int valuesOfShape(final int shape) {
    return (int) (word(shapeAt(shape)) >>> 32);
  }

  /** Whether the places of all values are in the table. */
  boolean hasValues() {
    return valuesWritten;
  }

  /** Whoever reads a value by its record calls this once when it comes to the page, which it holds. */
  void requireValues() {
    if (!valuesWritten) {
      RowPageOpener.current().writeValues(this);
    }
  }

  int nextValue() {
    return nextValue;
  }

  /** The places in front of a value of a shape are written, and nobody has to write them again. */
  void valuesAreWritten(final int shape, final int value) {
    nextValue = shape << SHIFT_OF_SHAPE | value;
    if (shape == shapes) {
      valuesWritten = true;
    }
  }

  /** Whether some scan has found that the page is one body with all rows live. */
  boolean isWhole() {
    return whole;
  }

  void foundWhole() {
    if (!whole) {
      whole = true;
    }
  }

  boolean wasScanned() {
    return scanned;
  }

  void scanned() {
    scanned = true;
  }

  /** How many slots a row covers, removed markers included. */
  public int coveredSlots() {
    return slots;
  }

  long word(final long at) {
    return load(frame, at);
  }

  static long load(final MemorySegment here, final long at) {
    RowFormDiagnostics.pageLongs(1);
    return here.get(LE.LONG, at);
  }

  /**
   * The run that covers a slot. The block of the slot says where rows start in it and has the run that
   * reaches into it and the first five that start there, so one block of 64 bytes is enough; if more
   * start there, all of them stand elsewhere, one behind the other.
   *
   * @return the run, which is negative, or a number that is not when no row covers the slot
   */
  long run(final int slot) {
    final long block = block(slot);
    final long starts = word(block);
    // Bits behind the slot are shifted out. A shift takes its count modulo 64, and so do the bits.
    final int upToSlot = Long.bitCount(starts << ~slot);
    final long runs = Long.bitCount(starts) <= RUNS_IN_BLOCK
        ? block + BLOCK_RUNS
        : word(block + BLOCK_ELSEWHERE);
    final long run = word(runs + (long) upToSlot * Long.BYTES);
    return slot <= ((int) (run >>> RUN_LAST_SHIFT) & TEN_BITS)
        ? run
        : 0;
  }

  /** Where the block of a slot is. The bit of a slot in it is its number modulo 64, in a block of 32 slots, too. */
  long block(final int slot) {
    return blocksAt + (long) (slot >>> blockShift) * BLOCK_BYTES;
  }

  /**
   * Copy all runs, in the order of their slots, for a reader that needs each of them once: this takes one pass over the
   * blocks, where asking {@link #run} for each run finds its block and its place anew.
   *
   * @param target with room for {@link RowRecords#SLOTS} runs
   * @return how many there are
   */
  int copyRuns(final long[] target) {
    if (hasNoBlocks) {
      return RowPageOpener.current().copyRuns(this, target);
    }
    int count = 0;
    final int blocks = RowRecords.SLOTS >>> blockShift;
    for (int i = 0; i < blocks; i++) {
      final long block = blocksAt + (long) i * BLOCK_BYTES;
      final int starts = Long.bitCount(word(block));
      if (starts != 0) {
        // The first of the list is the run that reaches into the block from the one in front.
        final long runs = starts <= RUNS_IN_BLOCK
            ? block + BLOCK_RUNS
            : word(block + BLOCK_ELSEWHERE);
        for (int run = 1; run <= starts; run++) {
          target[count++] = word(runs + (long) run * Long.BYTES);
        }
      }
    }
    return count;
  }

  /** Whether a row covers a slot, be it one of removed markers. */
  public boolean covers(final int slot) {
    return run(slot) < 0;
  }

  /**
   * The difference between a run that repeats and the one behind it.
   *
   * @param slots how many slots each of them has
   */
  static long toNextRun(final long slots) {
    return slots * (1L << RUN_ROW_SLOT_SHIFT | 1L << RUN_LAST_SHIFT | 1L << RUN_FIRST_SHIFT)
        + ((1L << RUN_RANK_SHIFT | 1L << RUN_ROW_SHIFT) - (1L << RUN_REPEATS_SHIFT));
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
    if (slots == RowRecords.SLOTS) {
      Arrays.fill(bitmap, 0, RowRecords.SLOTS >>> 6, -1L);
      return;
    }
    if (hasNoBlocks) {
      RowPageOpener.current().addCoveredTo(this, bitmap);
      return;
    }
    // One pass over the blocks, as in copyRuns: a merge asks this of every fragment.
    for (int i = 0; i < RowRecords.SLOTS >>> blockShift; i++) {
      final long block = blocksAt + (long) i * BLOCK_BYTES;
      final int starts = Long.bitCount(word(block));
      if (starts != 0) {
        final long runs = starts <= RUNS_IN_BLOCK
            ? block + BLOCK_RUNS
            : word(block + BLOCK_ELSEWHERE);
        for (int next = 1; next <= starts; next++) {
          final long run = word(runs + (long) next * Long.BYTES);
          addRange(bitmap, first(run), last(run));
        }
      }
    }
  }

  static void addRange(final long[] bitmap, final int first, final int last) {
    final int lastWord = last >>> 6;
    long from = -1L << first;
    for (int word = first >>> 6; word < lastWord; word++, from = -1L) {
      bitmap[word] |= from;
    }
    bitmap[lastWord] |= from & -1L >>> ~last;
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

  int entry(final long run, final int slot) {
    return (int) word(shapeAt(shape(run))) + (slot - rowSlot(run)) * ShapeEntry.LONGS;
  }

  private static long bits(final MemorySegment here, final long body, final long bit, final int width) {
    return load(here, body + (bit >>> 3)) >>> (bit & 7) & (1L << width) - 1;
  }

  private long signed(final long at, final int bytes) {
    final int free = Long.SIZE - bytes * Byte.SIZE;
    return word(at) << free >> free;
  }

  /**
   * A link of the root of a row. That it is a node key was checked when the page was opened, and so it is with every
   * other link (FMT-268).
   *
   * @param lanes where the lanes of the fragment are
   * @param root the node key of the root
   * @return the node key, or {@link RowRecords#NO_LINK}
   */
  long rootLink(final int lanes, final long body, final int link, final int row, final long root) {
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long at = lanes + (long) link * LANE_BYTES;
    final long lane = load(here, at + Long.BYTES);
    final long code = bits(here, body, (lane & BIT_MASK) + (long) row * ((int) (lane >>> LANE_STRIDE_SHIFT) & SIX_BITS),
        (int) (lane >>> LANE_WIDTH_SHIFT) & SIX_BITS);
    final int marks = (int) (lane >>> LANE_MARKS_SHIFT) & 3;
    if (code < marks) {
      if ((lane & LANE_NULL) != 0 && code == 0) {
        return RowRecords.NO_LINK;
      }
      return root + outlier(body, lane, row);
    }
    final long target = load(here, at) + code - marks;
    return (lane & LANE_RELATIVE) != 0
        ? root + target
        : target;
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

  /**
   * Give a reader both revisions of a row that is not one of removed markers, and say whether every row of the body has
   * the same: their codes have no bits then.
   */
  void revisions(final int lanes, final long body, final int row, final RowRecord reader) {
    RowFormDiagnostics.pageLongs(4);
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long at = lanes + (long) LANES_REVISIONS;
    final long previousBase = here.get(LE.LONG, at);
    final long previousLane = here.get(LE.LONG, at + Long.BYTES);
    final long lastBase = here.get(LE.LONG, at + LANE_BYTES);
    final long lastLane = here.get(LE.LONG, at + LANE_BYTES + Long.BYTES);
    if (((previousLane | lastLane) & (LANE_DICTIONARY | (long) SIX_BITS << LANE_WIDTH_SHIFT)) == 0) {
      reader.revisionsFound(revision(previousBase), revision(lastBase), true);
    } else {
      reader.revisionsFound(revision(coded(here, body, previousBase, previousLane, row)),
          revision(coded(here, body, lastBase, lastLane, row)), false);
    }
  }

  private static long coded(final MemorySegment here, final long body, final long base, final long lane, final int row) {
    RowFormDiagnostics.pageLongs(2);
    final int width = (int) (lane >>> LANE_WIDTH_SHIFT) & SIX_BITS;
    final long bit = (lane & BIT_MASK) + (long) row * ((int) (lane >>> LANE_STRIDE_SHIFT) & SIX_BITS);
    final long code = width == 0
        ? 0
        : here.get(LE.LONG, body + (bit >>> 3)) >>> (bit & 7) & (1L << width) - 1;
    if ((lane & LANE_DICTIONARY) == 0) {
      return base + code;
    }
    final int bytes = 1 << ((int) (lane >>> LANE_SIZE_SHIFT) & 3);
    final int free = Long.SIZE - bytes * Byte.SIZE;
    return here.get(LE.LONG, body + ((lane >>> LANE_LIST_SHIFT) & PLACE_MASK) + code * bytes) << free >> free;
  }

  private int revision(final long found) {
    if (found != (int) found) {
      throw damage("a row has revision " + found);
    }
    return (int) found;
  }

  /**
   * A listed value of the record of a reader. The reader keeps its place in the list of the body: the values of a record
   * stand side by side, and those of the next record follow, so the entry behind is the likely one for the next question.
   *
   * @param what a link or a count, as FMT-262 numbers them
   * @param likely a place to look at first, not negative
   */
  long listed(final int lanes, final long body, final int slot, final int what, final int likely, final RowRecord reader) {
    RowFormDiagnostics.pageLongs(3);
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long list = here.get(LE.LONG, lanes + (long) LANES_LISTED);
    final long keys = body + (list & PLACE_MASK);
    final int count = (int) (list >>> LISTED_COUNT_SHIFT) & RowPageLayout.LISTED_COUNT_MASK;
    final int key = slot << RowPageLayout.LISTED_SLOT_SHIFT | what;
    final int place = likely < count && here.get(LE.CHAR, keys + likely * (long) Short.BYTES) == key
        ? likely
        : placeOfListed(here, keys, count, key);
    reader.listedFound(place);
    return listedValue(here, list, keys, count, place);
  }

  /**
   * Add the node keys of the namespaces or of the attributes of an element to a list.
   *
   * @param lanesAndBody from {@link #lanesAt}
   */
  public void addKeys(final int entry, final long lanesAndBody, final long key, final boolean attributes, final LongList target) {
    final int namespaces = ShapeExtension.namespaces(entries, entry);
    final int from = attributes
        ? namespaces
        : 0;
    final int to = attributes
        ? namespaces + ShapeExtension.attributes(entries, entry)
        : namespaces;
    int listed = -1; // the list is rarely asked, and then it is asked how many keys in front are in it too
    for (int i = from; i < to; i++) {
      final int stored = ShapeExtension.key(entries, entry, i);
      if (stored != ShapeEntry.LISTED) {
        target.add(key + stored);
        continue;
      }
      listed = listed < 0
          ? listedInFront(entry, i)
          : listed + 1;
      target.add(key + listedKey((int) lanesAndBody, lanesAndBody >>> 32, (int) key & RowRecords.SLOTS - 1, listed));
    }
  }

  /** How many of the first keys of an element are in the list. */
  int listedInFront(final int entry, final int end) {
    int listed = 0;
    for (int i = 0; i < end; i++) {
      listed += ShapeExtension.key(entries, entry, i) == ShapeEntry.LISTED
          ? 1
          : 0;
    }
    return listed;
  }

  /** {@link #addKeys} for a copy. */
  public void addKeysOfCopy(final long run, final long key, final LongList namespaces, final LongList attributes) {
    try {
      final int entry = entryAt(run, key);
      final long lanes = lanesAt(run);
      addKeys(entry, lanes, key, false, namespaces);
      addKeys(entry, lanes, key, true, attributes);
      requireOpen();
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The number of attributes of an element, without their keys. */
  public int attributesOfCopy(final long run, final long key) {
    try {
      final int found = ShapeExtension.attributes(entries, entryAt(run, key));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The number of namespaces of an element, without their keys. */
  public int namespacesOfCopy(final long run, final long key) {
    try {
      final int found = ShapeExtension.namespaces(entries, entryAt(run, key));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /**
   * The key of a namespace or an attribute of an element, as the distance from it.
   *
   * @param rank how many of these the list has for the element in front of this one
   */
  long listedKey(final int lanes, final long body, final int slot, final int rank) {
    RowFormDiagnostics.pageLongs(2);
    final MemorySegment here = frame;
    final long list = here.get(LE.LONG, lanes + (long) LANES_LISTED);
    final long keys = body + (list & PLACE_MASK);
    final int count = (int) (list >>> LISTED_COUNT_SHIFT) & RowPageLayout.LISTED_COUNT_MASK;
    // The search gives the first one of several with the same key.
    final int first = placeOfListed(here, keys, count, slot << RowPageLayout.LISTED_SLOT_SHIFT | RowPageLayout.LISTED_KEY);
    return listedValue(here, list, keys, count, first + rank);
  }

  private static long listedValue(final MemorySegment here, final long list, final long keys, final int count, final int place) {
    final int bytes = 1 << ((int) (list >>> LISTED_SIZE_SHIFT) & 3);
    final int free = Long.SIZE - bytes * Byte.SIZE;
    return here.get(LE.LONG, keys + count * (long) Short.BYTES + place * (long) bytes) << free >> free;
  }

  private static int placeOfListed(final MemorySegment here, final long keys, final int count, final int key) {
    RowFormDiagnostics.pageLongs(1);
    if (here.get(LE.CHAR, keys) == key) { // who goes up the tree comes back to the root of the document each time
      return 0;
    }
    int low = 1;
    int high = count - 1;
    while (low < high) {
      RowFormDiagnostics.pageLongs(1);
      final int middle = low + high >>> 1;
      if (here.get(LE.CHAR, keys + middle * (long) Short.BYTES) < key) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  // ==================== A COPY OF A RECORD ====================

  // A copy has its node key and the run of its row, and reads a field when somebody asks, long after the reader has gone,
  // and nobody holds the page for it. So each of these looks first whether the page is there, because its memory may not
  // even be that of this process any more, and last whether it still was while it read. Whoever
  // reads all of a copy takes each long of the shape entry once, gives it to the methods below, which do not look, and
  // looks at the end with requireOpenAfterCopy.

  private void requireOpen() {
    VarHandle.loadLoadFence();
    if (closed) {
      throw new IllegalStateException(
          "Page " + pageKey() + " was given back. A copy of a record that outlives its page has to be unbound before");
    }
  }

  /** What a read of a copy failed of: memory that belongs to another page by now leads anywhere. */
  private RuntimeException failure(final RuntimeException thrown) {
    requireOpen();
    return thrown;
  }

  /** Where the lanes of the bodies of a row are, in the low half, and its body, in the high half. */
  public long lanesAt(final long run) {
    return word(shapeAt(shape(run)) + (long) Long.BYTES);
  }

  /** The place of the shape entry of the record of a copy. */
  public int entryAt(final long run, final long key) {
    requireOpen();
    return (int) word(shapesAt + (long) shape(run) * SHAPE_BYTES)
        + ((int) (key - firstKey) - rowSlot(run)) * ShapeEntry.LONGS;
  }

  /** The first long of a shape entry: the kind, the value and the path node key. */
  public long headAt(final int entry) {
    return entryLong(entry, 0);
  }

  /** The long of a shape entry with the name, the parent and the right sibling. */
  public long namesAt(final int entry) {
    return entryLong(entry, ShapeEntry.NAME);
  }

  /** The long of a shape entry with the left sibling and the children. */
  public long linksAt(final int entry) {
    return entryLong(entry, ShapeEntry.LINKS);
  }

  boolean hasHashes() {
    return hashesAt != NO_HASHES;
  }

  /** Where the hashes of the rows of a shape are and how many each row has, or 0 if its body has none. */
  long placeOfHashes(final int shape) {
    return word(hashesAt + (long) shape * Long.BYTES);
  }

  /**
   * The stored hash of a record whose kind has one.
   *
   * @param links the long from {@link #linksAt}
   */
  public long hash(final long links, final long run) {
    return hashesAt == NO_HASHES
        ? 0
        : hashInBody(links, run);
  }

  private long hashInBody(final long links, final long run) {
    final long place = placeOfHashes(shape(run));
    return place == 0
        ? 0
        : word((int) place + (rank(run) * (place >>> Integer.SIZE) + ShapeEntry.hashesInFront(links)) * Long.BYTES);
  }

  boolean hasLabels() {
    return labelsAt != NO_LABELS;
  }

  /** Where the steps of a shape are, and in the high half the labels of its fragment, or 0 if that has none. */
  long placeOfLabels(final int shape) {
    return word(labelsAt + (long) shape * Long.BYTES);
  }

  /**
   * The label of a record, as the slotted form has it. The reads of its parts stand together here, so that each
   * part is read once.
   *
   * @return its bytes, or {@code null} if it has no division: a document root, or any record of a resource without labels
   */
  public byte @Nullable [] label(final long run, final long key) {
    final long places = labelsAt == NO_LABELS
        ? 0
        : placeOfLabels(shape(run));
    if (places == 0) {
      return null;
    }
    RowFormDiagnostics.pageLongs(1);
    final MemorySegment here = frame;
    final int labels = (int) (places >>> Integer.SIZE);
    final int step = here.get(LE.INT, labels + LABELS_STEP);
    final int ownWay = stepAt(here, places, (int) (key - firstKey) - rowSlot(run));
    int length = 0;
    int way = ownWay;
    while ((way >>> RowLabels.STEP_PARENT_SHIFT & RowLabels.STEP_PARENT) != 0) {
      length += RowLabels.bytesOf((int) RowLabels.division(way & RowLabels.STEP_COUNT, step))
          + ((way >>> RowLabels.STEP_SORT_SHIFT & RowLabels.STEP_SORT) == RowLabels.CHILD
              ? 0
              : 1);
      requireOpen(); // the steps of another page may lead in a circle
      way = stepAt(here, places, (way >>> RowLabels.STEP_PARENT_SHIFT & RowLabels.STEP_PARENT) - 1);
    }
    final byte[] label;
    if ((way & RowLabels.STEP_NO_LABEL) != 0) { // below a document root, which adds nothing
      if (length == 0) {
        return null;
      }
      label = new byte[length];
    } else {
      RowFormDiagnostics.pageLongs(7);
      final int widths = here.get(LE.INT, labels + LABELS_WIDTHS);
      final int prefixBits = widths & 0xFF;
      final int width = prefixBits + (widths >>> 8 & 0xFF);
      final long body = here.get(LE.INT, labels + LABELS_BODY);
      final long word = bits(here, body, ((long) here.get(LE.INT, labels + LABELS_WORDS) << 3) + (long) row(run) * width, width);
      final int division = here.get(LE.INT, labels + LABELS_BASE) + (int) (word >>> prefixBits) * here.get(LE.INT, labels
          + LABELS_DIVISOR) + (way & RowLabels.STEP_COUNT) * step;
      final int offsetBits = widths >>> 16;
      final long offset = ((long) here.get(LE.INT, labels + LABELS_OFFSETS) << 3) + (word & (1L << prefixBits) - 1) * offsetBits;
      final long start = bits(here, body, offset, offsetBits);
      final int prefix = (int) (bits(here, body, offset + offsetBits, offsetBits) - start);
      final int end = prefix + RowLabels.bytesOf(division);
      length += end;
      requireOpen(); // another page may say any length
      label = new byte[length];
      MemorySegment.copy(here, ValueLayout.JAVA_BYTE, body + here.get(LE.INT, labels + LABELS_PREFIXES) + start, label, 0, prefix);
      RowLabels.writeInFront(label, end, division);
    }
    int at = length;
    for (way = ownWay; (way >>> RowLabels.STEP_PARENT_SHIFT & RowLabels.STEP_PARENT) != 0; way =
        stepAt(here, places, (way >>> RowLabels.STEP_PARENT_SHIFT & RowLabels.STEP_PARENT) - 1)) {
      at = RowLabels.writeInFront(label, at, (int) RowLabels.division(way & RowLabels.STEP_COUNT, step));
      final int sort = way >>> RowLabels.STEP_SORT_SHIFT & RowLabels.STEP_SORT;
      if (sort != RowLabels.CHILD) {
        label[--at] = (byte) RowLabels.byteOf(sort);
      }
    }
    return label;
  }

  private static int stepAt(final MemorySegment here, final long places, final int place) {
    RowFormDiagnostics.pageLongs(1);
    return here.get(LE.INT, (int) places + (long) place * Integer.BYTES);
  }

  /** The long of a shape entry with the counts. */
  public long countsAt(final int entry) {
    return entryLong(entry, ShapeEntry.COUNTS);
  }

  private long entryLong(final int entry, final int which) {
    RowFormDiagnostics.shapeLong();
    return entries[entry + which];
  }

  /** All that a copy has read since is right. */
  public void requireOpenAfterCopy() {
    requireOpen();
  }

  /** What to throw when a read of all of a copy failed with this. */
  public RuntimeException failureOfCopy(final RuntimeException thrown) {
    return failure(thrown);
  }

  /**
   * The previous revision of a row, in the low half, and the revision of its last change, in the high half.
   *
   * @param lanesAndBody from {@link #lanesAt}
   */
  public long revisions(final long run, final long lanesAndBody) {
    RowFormDiagnostics.pageLongs(4);
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long at = (int) lanesAndBody + (long) LANES_REVISIONS;
    final long body = lanesAndBody >>> 32;
    final int row = row(run);
    final int previous = revision(coded(here, body, here.get(LE.LONG, at), here.get(LE.LONG, at + Long.BYTES), row));
    final int last = revision(coded(here, body, here.get(LE.LONG, at + LANE_BYTES),
        here.get(LE.LONG, at + LANE_BYTES + Long.BYTES), row));
    return previous & 0xFFFF_FFFFL | (long) last << Integer.SIZE;
  }

  /** The previous revision of a row. */
  public int previousRevisionOfCopy(final long run) {
    return revisionOfCopy(run, LANES_REVISIONS);
  }

  /** The revision of the last change of a row. */
  public int lastModifiedRevisionOfCopy(final long run) {
    return revisionOfCopy(run, LANES_REVISIONS + LANE_BYTES);
  }

  private int revisionOfCopy(final long run, final int lane) {
    requireOpen();
    try {
      RowFormDiagnostics.pageLongs(3);
      final MemorySegment here = frame; // the checks of the segment are made once then
      final long lanesAndBody = here.get(LE.LONG, shapeAt(shape(run)) + (long) Long.BYTES);
      final long at = (int) lanesAndBody + (long) lane;
      final int revision = revision(
          coded(here, lanesAndBody >>> 32, here.get(LE.LONG, at), here.get(LE.LONG, at + Long.BYTES), row(run)));
      requireOpen();
      return revision;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The name key of the record of a copy. */
  public int nameKeyOfCopy(final long run, final long key) {
    try {
      final int found = ShapeEntry.nameKey(namesAt(entryAt(run, key)));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The key of the prefix of the name of the record of a copy, a kind of XML with a name; -1 if it has none. */
  public int prefixKeyOfCopy(final long run, final long key) {
    try {
      final int found = prefixKeyAt(entryAt(run, key));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #prefixKeyOfCopy} out of the shape entry from {@link #entryAt}. */
  public int prefixKeyAt(final int entry) {
    return ShapeExtension.prefixKey(entries, entry);
  }

  /** The key of the URI of the name of the record of a copy, a kind of XML with a name; -1 if it has none. */
  public int uriKeyOfCopy(final long run, final long key) {
    try {
      final int found = uriKeyAt(entryAt(run, key));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #uriKeyOfCopy} out of the shape entry from {@link #entryAt}. */
  public int uriKeyAt(final int entry) {
    return ShapeExtension.uriKey(entries, entry);
  }

  /** The path node key of the record of a copy. */
  public int pathNodeKeyOfCopy(final long run, final long key) {
    try {
      final int found = ShapeEntry.pathNodeKey(headAt(entryAt(run, key)));
      requireOpen();
      return found;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The node key of the parent of the record of a copy. */
  public long parentKeyOfCopy(final long run, final long key) {
    try {
      final long target = parentKey(namesAt(entryAt(run, key)), run, key);
      requireOpen();
      return target;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #parentKeyOfCopy} out of the long from {@link #namesAt}. */
  public long parentKey(final long names, final long run, final long key) {
    final int stored = ShapeEntry.parent(names);
    return stored > ShapeEntry.IN_LANE
        ? key + stored
        : farLinkAt(run, key, stored, RowRecords.PARENT);
  }

  /** The node key of the right sibling of the record of a copy. */
  public long rightSiblingKeyOfCopy(final long run, final long key) {
    try {
      final long target = rightSiblingKey(namesAt(entryAt(run, key)), run, key);
      requireOpen();
      return target;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #rightSiblingKeyOfCopy} out of the long from {@link #namesAt}. */
  public long rightSiblingKey(final long names, final long run, final long key) {
    final int stored = ShapeEntry.rightSibling(names);
    return stored > ShapeEntry.IN_LANE
        ? key + stored
        : farLinkAt(run, key, stored, RowRecords.RIGHT);
  }

  /** The node key of the left sibling of the record of a copy. */
  public long leftSiblingKeyOfCopy(final long run, final long key) {
    try {
      final long target = leftSiblingKey(linksAt(entryAt(run, key)), run, key);
      requireOpen();
      return target;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #leftSiblingKeyOfCopy} out of the long from {@link #linksAt}. */
  public long leftSiblingKey(final long links, final long run, final long key) {
    final int stored = ShapeEntry.leftSibling(links);
    return stored > ShapeEntry.IN_LANE
        ? key + stored
        : farLinkAt(run, key, stored, RowRecords.LEFT);
  }

  /** The node key of the first child of the record of a copy. */
  public long firstChildKeyOfCopy(final long run, final long key) {
    try {
      final long target = firstChildKey(linksAt(entryAt(run, key)), run, key);
      requireOpen();
      return target;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #firstChildKeyOfCopy} out of the long from {@link #linksAt}. */
  public long firstChildKey(final long links, final long run, final long key) {
    final int stored = ShapeEntry.firstChild(links);
    return stored > ShapeEntry.IN_LANE
        ? key + stored
        : farLinkAt(run, key, stored, RowRecords.FIRST);
  }

  /** The node key of the last child of the record of a copy. */
  public long lastChildKeyOfCopy(final long run, final long key) {
    try {
      final long target = lastChildKey(linksAt(entryAt(run, key)), run, key);
      requireOpen();
      return target;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #lastChildKeyOfCopy} out of the long from {@link #linksAt}. */
  public long lastChildKey(final long links, final long run, final long key) {
    final int stored = ShapeEntry.lastChild(links);
    return stored > ShapeEntry.IN_LANE
        ? key + stored
        : farLinkAt(run, key, stored, RowRecords.LAST);
  }

  /** The stored hash of the record of a copy, whose kind has one. */
  public long hashOfCopy(final long run, final long key) {
    try {
      final long stored = hash(linksAt(entryAt(run, key)), run);
      requireOpen();
      return stored;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The label of the record of a copy. */
  public byte @Nullable [] labelOfCopy(final long run, final long key) {
    requireOpen();
    try {
      final byte[] label = label(run, key);
      requireOpen();
      return label;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The label of a slot that the page has, {@code null} if it has none. */
  public byte @Nullable [] labelOfSlot(final int slot) {
    return label(run(slot), firstKey + slot);
  }

  /** The number of children of the record of a copy. */
  public long childCountOfCopy(final long run, final long key) {
    try {
      final long count = childCount(countsAt(entryAt(run, key)), run, key);
      requireOpen();
      return count;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #childCountOfCopy} out of the long from {@link #countsAt}. */
  public long childCount(final long counts, final long run, final long key) {
    final int stored = ShapeEntry.childCount(counts);
    return stored == ShapeEntry.COUNT_LISTED
        ? listedAt(run, key, RowPageLayout.LISTED_CHILDREN)
        : stored;
  }

  /** The number of descendants of the record of a copy, -1 in a resource that does not count them. */
  public long descendantCountOfCopy(final long run, final long key) {
    try {
      final long count = descendantCount(countsAt(entryAt(run, key)), run, key);
      requireOpen();
      return count;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #descendantCountOfCopy} out of the long from {@link #countsAt}. */
  public long descendantCount(final long counts, final long run, final long key) {
    final int stored = ShapeEntry.descendantCount(counts);
    return stored == ShapeEntry.COUNT_LISTED
        ? listedAt(run, key, RowPageLayout.LISTED_DESCENDANTS)
        : stored == ShapeEntry.COUNT_ABSENT
            ? RowRecords.COUNT_ABSENT
            : stored;
  }

  private long farLinkAt(final long run, final long key, final int stored, final int link) {
    if (stored == ShapeEntry.NONE) {
      return RowRecords.NO_LINK;
    }
    if (stored == ShapeEntry.LISTED) {
      return key + listedAt(run, key, link);
    }
    final long lanesAndBody = word(shapeAt(shape(run)) + (long) Long.BYTES);
    return rootLink((int) lanesAndBody, lanesAndBody >>> 32, link, row(run), firstKey + rowSlot(run));
  }

  private long listedAt(final long run, final long key, final int what) {
    RowFormDiagnostics.pageLongs(3);
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long lanesAndBody = here.get(LE.LONG, shapeAt(shape(run)) + (long) Long.BYTES);
    final long list = here.get(LE.LONG, (int) lanesAndBody + (long) LANES_LISTED);
    final long keys = (lanesAndBody >>> 32) + (list & PLACE_MASK);
    final int count = (int) (list >>> LISTED_COUNT_SHIFT) & RowPageLayout.LISTED_COUNT_MASK;
    final int place = placeOfListed(here, keys, count, (int) (key - firstKey) << RowPageLayout.LISTED_SLOT_SHIFT | what);
    return listedValue(here, list, keys, count, place);
  }

  /** What {@link RowRecord#valueReference()} says of the record of a copy. */
  private long referenceOfCopy(final long run, final long key) {
    requireOpen();
    final long at = shapeAt(shape(run));
    final long places = word(at);
    return referenceOf(places, headAt((int) places + ((int) (key - firstKey) - rowSlot(run)) * ShapeEntry.LONGS),
        lanesAt(run), run);
  }

  /**
   * What {@link RowRecord#valueReference()} says of the record of a copy.
   *
   * @param head from {@link #headAt}
   * @param lanesAndBody from {@link #lanesAt}
   */
  public long referenceAt(final long head, final long lanesAndBody, final long run) {
    return referenceOf(word(shapeAt(shape(run))), head, lanesAndBody, run);
  }

  private static long referenceOf(final long places, final long head, final long lanesAndBody, final long run) {
    return reference(ShapeEntry.valueClass(head), (int) (places >>> 32) + ShapeEntry.valueIndex(head) * VALUE_BYTES,
        (int) (lanesAndBody >>> 32), rank(run));
  }

  /** The value of a boolean of a row. */
  public boolean booleanOfCopy(final long run, final long key) {
    try {
      final boolean value = booleanValue(referenceOfCopy(run, key));
      requireOpen();
      return value;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** The value of a number of a row, of the type it was stored with. */
  public Number numberOfCopy(final long run, final long key) {
    try {
      final Number value = numberValue(referenceOfCopy(run, key));
      requireOpen();
      return value;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #readPrimitive} for a copy. */
  public byte readPrimitiveOfCopy(final long run, final long key, final long[] target, final int index) {
    try {
      final byte type = readPrimitive(referenceOfCopy(run, key), target, index);
      requireOpen();
      return type;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** A text of a row, as the bytes that were stored. */
  public byte[] textOfCopy(final long run, final long key) {
    try {
      final byte[] text = textAt(referenceOfCopy(run, key));
      requireOpen();
      return text;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #text(long)} for a copy, which does not make an array as long as other memory says. */
  public byte[] textAt(final long reference) {
    if (classOf(reference) != ValueClass.TEXT) {
      return text(reference);
    }
    final long found = findText(reference);
    requireOpen();
    final byte[] text = new byte[(int) (found >>> 32)];
    copy((int) found, text, text.length);
    return text;
  }

  /** {@link #copyText(long, byte[])} for a copy. */
  public int copyTextOfCopy(final long run, final long key, final byte[] target) {
    try {
      final int length = copyText(referenceOfCopy(run, key), target);
      requireOpen();
      return length;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
  }

  /** {@link #isText} for a copy. */
  public boolean isTextOfCopy(final long run, final long key, final byte[] expected) {
    try {
      final boolean same = isText(referenceOfCopy(run, key), expected);
      requireOpen();
      return same;
    } catch (final RuntimeException thrown) {
      throw failure(thrown);
    }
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
    return number(classOf(reference), valueOf(reference), bodyOf(reference), rankOf(reference));
  }

  /** The value of a boolean, by the reference to it. */
  public boolean booleanValue(final long reference) {
    return number(reference) != 0;
  }

  /** The number of a value whose place is known, one that its class has. */
  long number(final int valueClass, final long at, final long body, final int rank) {
    final long number = anyNumber(at, body, rank);
    final boolean possible = switch (valueClass) {
      case ValueClass.INTEGER -> number == (int) number;
      case ValueClass.BOOLEAN -> number >>> 1 == 0;
      case ValueClass.LONG, ValueClass.DOUBLE -> true;
      default -> TimestampText.isTime(number, valueClass);
    };
    if (!possible) {
      throw impossible(number, valueClass);
    }
    return number;
  }

  /**
   * Write the text of a time.
   *
   * @param target with room for it
   * @return its length
   */
  int writeTime(final int timeClass, final long at, final long body, final int rank, final byte[] target) {
    final long time = anyNumber(at, body, rank);
    final int length = TimestampText.writeIfTime(time, timeClass, target, 0);
    if (length == 0) {
      throw impossible(time, timeClass);
    }
    return length;
  }

  private SirixIOException impossible(final long number, final int valueClass) {
    return damage("the number " + number + " is not one of class " + valueClass);
  }

  /** What a number column has for a row. Whether its class has such a number is for the caller to ask. */
  private long anyNumber(final long at, final long body, final int rank) {
    final MemorySegment here = frame; // the checks of the segment are made once then
    final long where = load(here, at + Long.BYTES);
    final int width = (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS;
    final long bit = (where & BIT_MASK) + (long) rank * ((int) (where >>> VALUE_STRIDE_SHIFT) & SEVEN_BITS);
    // A value of 64 bits starts at a whole byte, every other has at most 56. The highest bit of the width, which only 64 has,
    // becomes the whole mask.
    long code = load(here, body + (bit >>> 3)) >>> (bit & 7)
        & ((1L << width) - 1 | where << Long.SIZE - 7 - VALUE_WIDTH_SHIFT >> Long.SIZE - 1);
    final long divisor = where >>> VALUE_DIVISOR_SHIFT;
    if (divisor != 0) {
      // The product of 128 bits instead of a division, which is the slowest instruction there is.
      final long above = Math.unsignedMultiplyHigh(code, divisor);
      code *= divisor;
      if ((above | code >>> Long.SIZE - 1) != 0) {
        throw damage("a number is larger than a number can be");
      }
    }
    return load(here, at) + code;
  }

  /** The bytes of a body and of the texts that the page has behind it. */
  int heldBytes(final int fragment) {
    return frame.get(LE.INT, lanesOf(fragment) + (long) LANES_TEXTS_END);
  }

  /**
   * Find a value of a text column: its place in the frame, and in the high 32 bits its length, or
   * {@link PackedTexts#PACKED} for a number that the page has only as a number.
   */
  long findText(final long reference) {
    return findText(valueOf(reference), bodyOf(reference), rankOf(reference));
  }

  private long findText(final long at, final long body, final int rank) {
    return findText(word(at), word(at + Long.BYTES), body, rank);
  }

  /**
   * @param texts the first long of the value
   * @param where the second one
   */
  long findText(final long texts, final long where, final long body, final int rank) {
    final MemorySegment here = frame; // the checks of the segment are made once then
    if (where < 0) {
      return PackedTexts.find(here, body, texts, where, rank, pageKey());
    }
    final long bit = (where & BIT_MASK) + (long) rank * ((int) (where >>> VALUE_STRIDE_SHIFT) & SEVEN_BITS);
    // Each way is a method of its own, so that the compiler can put it where it is called.
    return texts < 0
        ? findInDictionary(here, texts, where, body, bit)
        : findInRow(here, texts, where, body, bit);
  }

  private long findInDictionary(final MemorySegment here, final long texts, final long where, final long body,
      final long bit) {
    final long code = bits(here, body, bit, (int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS);
    final long different = texts >>> DIFFERENT_SHIFT & TEN_BITS;
    if (code >= different) {
      throw damage("a value names text " + code + " of " + different);
    }
    final int width = (int) (texts >>> OFFSET_WIDTH_SHIFT) & FIVE_BITS;
    final long offset = ((texts & PLACE_MASK) << 3) + code * width;
    // Two offsets have 36 bits at most, so one load has both wherever they start.
    final long offsets = load(here, body + (offset >>> 3)) >>> (offset & 7);
    final long mask = (1L << width) - 1;
    final long start = offsets & mask;
    return body + (texts >>> TEXTS_SHIFT & PLACE_MASK) + start | (offsets >>> width & mask) - start << 32;
  }

  /** The start and the two ends are in one word of at most 56 bits (FMT-264), so one load has them all. */
  private long findInRow(final MemorySegment here, final long texts, final long where, final long body, final long bit) {
    final int startBack = (int) (texts >>> OWN_START_BACK_SHIFT) & SIX_BITS;
    final long first = bit - startBack;
    final long word = load(here, body + (first >>> 3)) >>> (first & 7);
    final long group = word & (1L << (int) (where >>> OWN_START_WIDTH_SHIFT & FIVE_BITS)) - 1;
    // The text in front in the same group ends where this one starts; its width is 0 when there is none.
    final long start = group + (word >>> startBack - (int) (where >>> OWN_FRONT_BACK_SHIFT & SIX_BITS)
        & (1L << (int) (where >>> OWN_FRONT_WIDTH_SHIFT & FIVE_BITS)) - 1);
    final long end = group + (word >>> startBack & (1L << ((int) (where >>> VALUE_WIDTH_SHIFT) & SEVEN_BITS)) - 1);
    if (start > end || end > (texts >>> OWN_BYTES_SHIFT & PLACE_MASK)) {
      throw damage(TEXT_LEAVES_ITS_ROW);
    }
    return body + (texts & PLACE_MASK) + start | end - start << 32;
  }

  /**
   * The text of a record, as the bytes that were stored.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a text
   */
  public byte[] text(final long reference) {
    return text(classOf(reference), valueOf(reference), bodyOf(reference), rankOf(reference));
  }

  byte[] text(final int valueClass, final long at, final long body, final int rank) {
    if (valueClass != ValueClass.TEXT) {
      final byte[] text = new byte[TimestampText.length(valueClass)];
      writeTime(valueClass, at, body, rank, text);
      return text;
    }
    return textOfPlace(findText(at, body, rank));
  }

  byte[] textOfPlace(final long found) {
    final byte[] text = new byte[(int) (found >>> 32)];
    copy((int) found, text, text.length);
    return text;
  }

  /** Most texts are short, and for those the call of a copy costs more than the bytes: eight are taken at a time. */
  private void copy(final long from, final byte[] target, final int length) {
    if (length < Long.BYTES || length > SHORT_TEXT) {
      MemorySegment.copy(frame, ValueLayout.JAVA_BYTE, from, target, 0, length);
      return;
    }
    final MemorySegment here = frame; // the checks of the segment are made once then
    // The last eight overlap those in front of them.
    final int last = length - Long.BYTES;
    for (int i = 0; i < last; i += Long.BYTES) {
      LONG_LE.set(target, i, load(here, from + i));
    }
    LONG_LE.set(target, last, load(here, from + last));
  }

  /**
   * Write the text of a record into an array.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a text
   * @return its length, or -1 - length when {@code target} has fewer bytes, and then nothing is written
   */
  public int copyText(final long reference, final byte[] target) {
    return copyText(classOf(reference), valueOf(reference), bodyOf(reference), rankOf(reference), target);
  }

  int copyText(final int valueClass, final long at, final long body, final int rank, final byte[] target) {
    if (valueClass != ValueClass.TEXT) {
      // Most arrays have room for every time, and for those the class need not say how long it is.
      return target.length < TimestampText.MAX_LENGTH && target.length < TimestampText.length(valueClass)
          ? -1 - TimestampText.length(valueClass)
          : writeTime(valueClass, at, body, rank, target);
    }
    return copyTextOfPlace(findText(at, body, rank), target);
  }

  int copyTextOfPlace(final long found, final byte[] target) {
    final int length = (int) (found >>> 32);
    if (length > target.length) {
      return -1 - length;
    }
    copy((int) found, target, length);
    return length;
  }

  /** Whether the text of a record is this one. Nothing is allocated. */
  public boolean isText(final long reference, final byte[] expected) {
    return isText(classOf(reference), valueOf(reference), bodyOf(reference), rankOf(reference), expected);
  }

  boolean isText(final int valueClass, final long at, final long body, final int rank, final byte[] expected) {
    if (valueClass != ValueClass.TEXT) {
      return TimestampText.length(valueClass) == expected.length
          && TimestampText.isText(number(valueClass, at, body, rank), valueClass, expected);
    }
    return isTextOfPlace(findText(at, body, rank), expected);
  }

  boolean isTextOfPlace(final long found, final byte[] expected) {
    return (int) (found >>> 32) == expected.length && hasBytes((int) found, expected);
  }

  /** Whether these bytes stand at a place of the frame. Eight are compared at a time, the last ones twice. */
  // Sonar S1905: the cast to long is the call-site type of the handle read. Without it the call no
  // longer matches the handle exactly.
  @SuppressWarnings("java:S1905")
  private boolean hasBytes(final long at, final byte[] expected) {
    final MemorySegment here = frame; // the checks of the segment are made once then
    if (expected.length >>> 3 == 0) {
      for (int i = 0; i < expected.length; i++) {
        if (here.get(ValueLayout.JAVA_BYTE, at + i) != expected[i]) {
          return false;
        }
      }
      return true;
    }
    int from = 0;
    for (int words = expected.length - 1 >>> 3; words != 0; words--, from += Long.BYTES) {
      if (load(here, at + from) != (long) LONG_LE.get(expected, from)) {
        return false;
      }
    }
    final int last = expected.length - Long.BYTES;
    return load(here, at + last) == (long) LONG_LE.get(expected, last);
  }

  /**
   * The number of a record, of the type it was stored with.
   *
   * @param reference from {@link RowRecord#valueReference()} of a record with a number
   */
  public Number numberValue(final long reference) {
    return numberValue(classOf(reference), valueOf(reference), bodyOf(reference), rankOf(reference));
  }

  Number numberValue(final int valueClass, final long at, final long body, final int rank) {
    return switch (valueClass) {
      case ValueClass.INTEGER -> (int) number(valueClass, at, body, rank);
      case ValueClass.LONG -> number(valueClass, at, body, rank);
      case ValueClass.DOUBLE -> Double.longBitsToDouble(number(valueClass, at, body, rank));
      default -> bytesNumber(at, body, rank);
    };
  }

  /** A number that is stored as its tag and its bytes. */
  private Number bytesNumber(final long at, final long body, final int rank) {
    final long texts = word(at);
    final long where = word(at + Long.BYTES);
    final long found = findText(texts, where, body, rank);
    if (found == PackedTexts.PACKED) {
      return PackedTexts.decimalNumber(frame, body, texts, where, rank, pageKey());
    }
    return numberAt(found);
  }

  /**
   * The decimal number of a value for which {@link #findText} answers {@link PackedTexts#PACKED}, without its point.
   *
   * @param scale gets the digits behind the point, or {@link KeyValueLeafPage#DECIMAL_SCALE_UNAVAILABLE} as
   *        {@link KeyValueLeafPage#decimalAt} says it
   */
  long packedDecimal(final long reference, final int[] scale) {
    final long at = valueOf(reference);
    final long body = bodyOf(reference);
    final long first = load(frame, at);
    final long where = load(frame, at + Long.BYTES);
    final long raw = PackedTexts.raw(frame, body, first, where, rankOf(reference), pageKey());
    return PackedTexts.decimal(raw, PackedTexts.base(frame, body, first, where), PackedTexts.largestScale(first, where),
        PackedTexts.scaleBits(first, where), scale, pageKey());
  }

  /** Write the bytes of such a value, as they were stored, and return how many. */
  int writePackedNumber(final long reference, final byte[] target) {
    final long at = valueOf(reference);
    return PackedTexts.write(frame, bodyOf(reference), load(frame, at), load(frame, at + Long.BYTES), rankOf(reference), true,
        target, pageKey());
  }

  /** The number whose tag and bytes are at a place that {@link #findText} gave, which is not {@link PackedTexts#PACKED}. */
  Number numberAt(final long found) {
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
