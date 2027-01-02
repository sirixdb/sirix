package io.sirix.page.row;

import io.sirix.node.LE;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.List;

import static io.sirix.page.row.RowPage.BLOCK_BYTES;
import static io.sirix.page.row.RowPage.LANES_BYTES;
import static io.sirix.page.row.RowPage.LANE_BYTES;
import static io.sirix.page.row.RowPage.RUNS_IN_BLOCK;
import static io.sirix.page.row.RowPage.SHAPE_BYTES;
import static io.sirix.page.row.RowPage.VALUE_BYTES;

/**
 * Makes a {@link RowPage}: from the body of a page as it is stored, which is checked once and
 * completely (FMT-268), or from the pages of several fragments (FMT-272, rule 6). It keeps its working
 * memory between pages and belongs to one thread.
 */
public final class RowPageOpener {

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RowPageOpener> SCRATCH = ThreadLocal.withInitial(RowPageOpener::new);

  private static final int WORDS = RowRecords.SLOTS >>> 6;
  /**
   * How many places a scan that comes back writes. A page of wide records has a thousand and to write them takes twice as
   * long as to find a few lanes, so all at once would make the second scan the dearest one.
   */
  private static final int PLACES_OF_A_SCAN = 64;
  /** With more rows than this a block has 32 slots and not 64. */
  private static final int ROWS_OF_LARGE_BLOCKS = 64;
  private static final int NOT_USED = -1;

  /** The largest body of a page (FMT-260). */
  public static final int MAX_BODY_BYTES = 262_080;
  /** So many bytes may the bodies of the fragments have together that {@link #merge} takes. */
  public static final int MAX_MERGED_BYTES = RowPage.MAX_FRAME_BYTES >>> 1;

  private final RowPageDirectory directory = new RowPageDirectory();
  /** The page of whose body {@link #directory} knows everything, and which of its bodies that is. */
  private @Nullable RowPage pageOfDirectory;
  private int fragmentOfDirectory;
  /** The page without blocks whose runs are here. */
  private @Nullable RowPage pageOfRuns;

  // The runs of the page that is being made, by their first slot.
  private final long[] starts = new long[WORDS];
  private final long[] runAt = new long[RowRecords.SLOTS];
  private int runs;
  private int slots;
  private int overflowValues;

  // The shapes that a merged page takes: the fragment and the shape there.
  private final int[] fragmentOfShape = new int[RowRecords.SLOTS];
  private final int[] shapeInFragment = new int[RowRecords.SLOTS];
  private final int[] numberOfShape = new int[RowRecords.SLOTS];
  private final int[] mergedShape = new int[RowRecords.SLOTS];
  private int shapes;

  // Where the parts of the new page are.
  private MemorySegment frame = MemorySegment.NULL;
  private int blocksAt;
  private int blockShift;
  private int lanesAt;
  private int shapesAt;
  private int sourcesAt;
  private int valuesAt;
  private int runsAt;
  private int hashesAt;
  private int labelsAt;
  private int stepsAt;
  /** How many records all shapes of the page have together, on a page with labels. */
  private int stepsOfShapes;

  private RowPageOpener() {}

  /** The opener of this thread. */
  public static RowPageOpener current() {
    return SCRATCH.get();
  }

  /**
   * How many bytes to allocate for a stored body so that its table probably fits in behind it.
   *
   * @param bodyBytes the bytes of the body
   */
  public static int frameBytes(final int bodyBytes) {
    return bodyBytes + (bodyBytes >>> 1) + LANES_BYTES + RowRecords.SLOTS;
  }

  /**
   * Open the body of a stored page.
   *
   * @param image has the body from its first byte on, and at least eight bytes more. The page takes it
   *        over, or gives it back to the allocator if it is too small for the table; if this method throws, it still belongs to the
   *        caller
   * @param bodyBytes the bytes of the body
   * @param pageKey the page key
   * @param table a shape table that has the shapes of the page
   * @throws io.sirix.exception.SirixIOException if the page is damaged, with what is wrong
   */
  public RowPage open(final MemorySegment image, final int bodyBytes, final long pageKey, final ShapeTable table) {
    return open(image, bodyBytes, pageKey, table, false);
  }

  /**
   * As {@link #open(MemorySegment, int, long, ShapeTable)} for a page that one scan reads through {@link RowLanes} and nobody else sees.
   * It gets no blocks, which are for the record of a slot and half of the work on a page of few rows. Such a page answers
   * {@link RowPage#copyRuns} and {@link RowPage#addCoveredTo} from this scratch, and nothing that asks for one slot.
   */
  public RowPage openForScan(final MemorySegment image, final int bodyBytes, final long pageKey,
      final ShapeTable table) {
    return open(image, bodyBytes, pageKey, table, true);
  }

  private RowPage open(final MemorySegment image, final int bodyBytes, final long pageKey, final ShapeTable table,
      final boolean forScan) {
    pageOfDirectory = null;
    directory.open(image, 0, bodyBytes, pageKey, table);
    clear();
    addRunsOfRows();
    if (directory.columns.hasOverflow) {
      for (int row = 0; row < directory.rows; row++) {
        overflowValues += directory.overflowValues(directory.shapeOfRow[row]);
      }
    }
    shapes = directory.shapes;
    final int textsEnd = directory.placeTexts(bodyBytes);
    stepsOfShapes = directory.hasLabels()
        ? directory.firstStep[shapes]
        : 0;
    final int used = place(aligned(textsEnd), 1, directory.columns.places, 0, directory.hasHashes());
    final boolean fits = used <= image.byteSize();
    frame = fits
        ? image
        : RowFrames.allocate(used);
    // Nothing from here on can fail: every check is made.
    if (!fits) {
      MemorySegment.copy(image, 0, frame, 0, bodyBytes);
      RowFrames.release(image);
      directory.moveTo(frame);
    }
    writeLanes(bodyBytes, textsEnd);
    for (int shape = 0; shape < shapes; shape++) {
      writeShape(shape, directory.firstLongOfShape[shape],
          valuesAt + directory.columns.firstPlace[shape] * VALUE_BYTES, lanesAt, 0);
    }
    if (directory.hasHashes()) {
      for (int shape = 0; shape < shapes; shape++) {
        frame.set(LE.LONG, hashesAt + (long) shape * Long.BYTES, directory.placeOfHashes(shape));
      }
    }
    if (stepsOfShapes != 0) {
      writeLabels();
    }
    // A merge reads how many values a shape has from the shape behind it.
    writeShape(shapes, 0, valuesAt + directory.columns.places * VALUE_BYTES, lanesAt, 0);
    // Whoever finds out that a value has no overflow page asks for single slots.
    final boolean withBlocks = !forScan || overflowValues != 0;
    if (withBlocks) {
      writeBlocks();
    }
    final RowPage opened = page(used, pageKey, table, directory.entries, 1);
    if (!withBlocks) {
      opened.leaveOutBlocks();
      pageOfRuns = opened;
    }
    pageOfDirectory = opened;
    fragmentOfDirectory = 0;
    return opened;
  }

  private void addRunsOfRows() {
    for (int row = 0; row < directory.rows; row++) {
      final int first = directory.slotOfRow[row];
      final int shape = directory.shapeOfRow[row];
      addRun(run(first, first, first + directory.recordsOfShape[shape] - 1, shape, directory.rankOfRow[row], row));
    }
  }

  // ==================== THE RUNS OF A PAGE WITHOUT BLOCKS ====================

  /** Have the runs of a page that was opened for a scan. Those of the one that was opened last are here already. */
  private void takeRuns(final RowPage page) {
    if (page != pageOfRuns) {
      read(page, 0);
      clear();
      addRunsOfRows();
      pageOfRuns = page;
    }
  }

  /** {@link RowPage#copyRuns} of a page without blocks. */
  int copyRuns(final RowPage page, final long[] target) {
    takeRuns(page);
    int count = 0;
    for (int word = 0; word < WORDS; word++) {
      for (long rest = starts[word]; rest != 0; rest &= rest - 1) {
        target[count++] = runAt[(word << 6) + Long.numberOfTrailingZeros(rest)];
      }
    }
    return count;
  }

  /** {@link RowPage#addCoveredTo} of a page without blocks. */
  void addCoveredTo(final RowPage page, final long[] bitmap) {
    takeRuns(page);
    for (int word = 0; word < WORDS; word++) {
      for (long rest = starts[word]; rest != 0; rest &= rest - 1) {
        final long run = runAt[(word << 6) + Long.numberOfTrailingZeros(rest)];
        RowPage.addRange(bitmap, RowPage.first(run), RowPage.last(run));
      }
    }
  }

  // ==================== THE PLACES OF VALUES ====================

  /**
   * Know everything of a body of a page. It was checked when the page was opened, so this fails only for lost memory. The
   * directory reads the frame of the page from then on, so the caller holds the page.
   */
  private void read(final RowPage page, final int fragment) {
    if (isRead(page, fragment)) {
      return;
    }
    pageOfDirectory = null;
    directory.openAgain(page.frame(), page.bodyAt(fragment), page.bodyBytes(fragment), page.pageKey(), page.shapes());
    directory.placeTexts(page.bodyBytes(fragment));
    pageOfDirectory = page;
    fragmentOfDirectory = fragment;
  }

  private boolean isRead(final RowPage page, final int fragment) {
    return page == pageOfDirectory && fragment == fragmentOfDirectory;
  }

  /**
   * Write the places of all values of a page (FMT-272, rule 3), and the texts of its packed columns (FMT-278). Two threads may do so at the same time, as both write the
   * same; the caller holds the page.
   */
  void writeValues(final RowPage page) {
    writeValues(page, Integer.MAX_VALUE);
  }

  /** The same for the next values, and not for more than so many. */
  private void writeValues(final RowPage page, final int most) {
    final int used = page.usedShapes();
    int fragment = NOT_USED;
    final int next = page.nextValue();
    int shape = next >>> RowPage.SHIFT_OF_SHAPE;
    int value = next & RowRecords.SLOTS - 1;
    int left = most;
    while (shape < used && left > 0) {
      final int of = page.fragmentOfShape(shape);
      if (of != fragment) { // the shapes of a fragment stand side by side
        fragment = of;
        read(page, fragment);
      }
      final int inBody = page.shapeInBody(shape);
      final int written = Math.min(left, directory.values(inBody) - value);
      directory.writeValues(inBody, value, written, page.frame(), page.valuesOfShape(shape));
      left -= written;
      value += written;
      if (value == directory.values(inBody)) {
        value = 0;
        shape++;
      }
    }
    page.valuesAreWritten(shape, value);
  }

  /**
   * Write the place of one value of a page whose places are not written, with the texts if its column is packed.
   *
   * @param shape a shape of the page
   * @param index the number of the value in the shape
   */
  void writeValue(final RowPage page, final int shape, final int index) {
    read(page, page.fragmentOfShape(shape));
    final int inBody = page.shapeInBody(shape);
    final int place = directory.columns.firstPlace[inBody] + index;
    directory.placeValues(inBody, place);
    directory.writeTexts(inBody, place);
    directory.writeValue(place, page.frame(), page.valuesOfShape(shape) + (long) index * VALUE_BYTES);
  }

  /**
   * A scan wants lanes of a page whose places are not written (FMT-279, rule 9). Pages that are read again and again get
   * some more each time, but not from a second scan of the page that was just opened.
   */
  void beginScan(final RowPage page) {
    if (page.wasScanned() && !(page.fragments() == 1 && isRead(page, 0))) {
      writeValues(page, PLACES_OF_A_SCAN);
    }
    page.scanned();
  }

  /** The labels of the records without a row of the page that was opened last, {@code null} if there are none. */
  public @Nullable LabelsBesideRows labelsBeside() {
    return directory.labelsBeside();
  }

  /** How many records of the page that was opened last have their value in an overflow page. */
  public int overflowValues() {
    return overflowValues;
  }

  /**
   * Put what is left of the pages of several fragments into one. The bodies are copied as they are.
   *
   * @param fragments opened pages of one page key, newest first. They stay open
   * @param table the shape table of the revision that is read, whatever table a fragment was opened with. A
   *        fragment from a cache may know shapes of revisions that were cut off since, or miss new ones
   * @param live for each fragment the slots that count, 16 words each. A slot may be live in one
   *        fragment only; one that no row of the fragment covers is ignored
   * @return the page, or {@code null} when no row is left
   * @throws IllegalArgumentException if the fragments are not of one page, or their bodies are larger
   *         than a page can be
   * @throws io.sirix.exception.SirixIOException if a row that is live has a shape that the table does not have
   */
  public @Nullable RowPage merge(final List<RowPage> fragments, final ShapeTable table, final long[] live) {
    clear();
    final long pageKey = fragments.getFirst().pageKey();
    int values = 0;
    int kept = 0;
    long bytes = 0;
    boolean hashes = false;
    boolean labels = false;
    for (int i = 0; i < fragments.size(); i++) {
      final RowPage fragment = fragments.get(i);
      if (fragment.pageKey() != pageKey || fragment.fragments() != 1) {
        throw new IllegalArgumentException("Row page " + fragment.pageKey() + " with " + fragment.fragments()
            + " fragments is no fragment of page " + pageKey);
      }
      final int before = runs;
      values += addLiveRuns(fragment, i, table.size(), live);
      if (runs != before) {
        kept++;
        hashes |= fragment.hasHashes();
        labels |= fragment.hasLabels();
        bytes += aligned(fragment.heldBytes(0));
      }
    }
    if (kept == 0) {
      return null;
    }
    if (bytes > MAX_MERGED_BYTES) {
      throw new IllegalArgumentException("The fragments of page " + pageKey + " have " + bytes + " bytes");
    }
    // Before memory is taken, because a shape that is loaded here can be damaged.
    final ShapeStore store = table.with(numberOfShape, shapes);
    stepsOfShapes = labels
        ? recordsOfShapes(store.directory)
        : 0;
    final int used = place((int) bytes, kept, values, hasShapesAsInBody(kept)
        ? 0
        : shapes, hashes);
    frame = RowFrames.allocate(used);
    copyFragments(fragments, store.directory);
    if (labels) {
      copyLabels(fragments, store.directory);
    }
    writeBlocks();
    return page(used, pageKey, table, store.entries, kept);
  }

  private void clear() {
    pageOfRuns = null;
    Arrays.fill(starts, 0);
    runs = 0;
    slots = 0;
    overflowValues = 0;
    shapes = 0;
  }

  private static int aligned(final int bytes) {
    return bytes + BLOCK_BYTES - 1 & -BLOCK_BYTES;
  }

  private static long run(final int rowSlot, final int first, final int last, final int shape, final int rank,
      final int row) {
    return RowPage.RUN_PRESENT | rowSlot | (long) last << RowPage.RUN_LAST_SHIFT
        | (long) shape << RowPage.RUN_SHAPE_SHIFT | (long) rank << RowPage.RUN_RANK_SHIFT
        | (long) row << RowPage.RUN_ROW_SHIFT | (long) first << RowPage.RUN_FIRST_SHIFT;
  }

  private void addRun(final long run) {
    final int first = RowPage.first(run);
    starts[first >>> 6] |= 1L << first;
    runAt[first] = run;
    runs++;
    slots += RowPage.last(run) - first + 1;
  }

  /** Add what is live of the rows of a fragment, and return how many values the shapes have that are new. */
  private int addLiveRuns(final RowPage fragment, final int number, final int shapesOfTable, final long[] live) {
    Arrays.fill(mergedShape, 0, fragment.usedShapes(), NOT_USED);
    int values = 0;
    int slot = nextLive(live, number, 0);
    while (slot < RowRecords.SLOTS) {
      final long run = fragment.run(slot);
      if (run >= 0) {
        slot = nextLive(live, number, slot + 1);
        continue;
      }
      final int shape = RowPage.shape(run);
      if (mergedShape[shape] == NOT_USED) {
        final int shapeNumber = fragment.shapeNumber(shape);
        if (shapeNumber >= shapesOfTable) {
          throw fragment.damage("it has a shape that the shape table does not have");
        }
        numberOfShape[shapes] = shapeNumber;
        fragmentOfShape[shapes] = number;
        shapeInFragment[shapes] = shape;
        mergedShape[shape] = shapes++;
        values += valueBytes(fragment, shape) / VALUE_BYTES;
      }
      final int end = Math.min(RowPage.last(run) + 1, nextDead(live, number, slot));
      addRun(run(RowPage.rowSlot(run), slot, end - 1, mergedShape[shape], RowPage.rank(run), RowPage.row(run)));
      slot = nextLive(live, number, end);
    }
    return values;
  }

  /** The first slot from {@code slot} on that is not live, or the number of slots. */
  private static int nextDead(final long[] live, final int fragment, final int slot) {
    int word = slot >>> 6;
    long rest = ~live[fragment * WORDS + word] & -1L << slot;
    while (rest == 0) {
      if (++word == WORDS) {
        return RowRecords.SLOTS;
      }
      rest = ~live[fragment * WORDS + word];
    }
    return (word << 6) + Long.numberOfTrailingZeros(rest);
  }

  /** The first live slot from {@code slot} on, or the number of slots. */
  private static int nextLive(final long[] live, final int fragment, final int slot) {
    if (slot >= RowRecords.SLOTS) {
      return RowRecords.SLOTS;
    }
    int word = slot >>> 6;
    long rest = live[fragment * WORDS + word] & -1L << slot;
    while (rest == 0) {
      if (++word == WORDS) {
        return RowRecords.SLOTS;
      }
      rest = live[fragment * WORDS + word];
    }
    return (word << 6) + Long.numberOfTrailingZeros(rest);
  }

  /** Whether what is left is of one body, and its shapes got the numbers that they have there. */
  private boolean hasShapesAsInBody(final int fragments) {
    if (fragments != 1) {
      return false;
    }
    for (int shape = 0; shape < shapes; shape++) {
      if (shapeInFragment[shape] != shape) {
        return false;
      }
    }
    return true;
  }

  private static int valueBytes(final RowPage fragment, final int shape) {
    return fragment.valuesOfShape(shape + 1) - fragment.valuesOfShape(shape);
  }

  /** Copy bodies, lanes and shapes, and say for each shape which one of its body it is. The fragments with a run are those with a shape. */
  private void copyFragments(final List<RowPage> fragments, final long[] shapesOfTable) {
    int bodyAt = 0;
    int lanes = lanesAt;
    int values = valuesAt;
    int fragment = NOT_USED;
    for (int shape = 0; shape < shapes; shape++) {
      final RowPage source = fragments.get(fragmentOfShape[shape]);
      if (fragmentOfShape[shape] != fragment) {
        if (fragment != NOT_USED) {
          bodyAt += aligned(fragments.get(fragment).heldBytes(0));
          lanes += LANES_BYTES;
        }
        fragment = fragmentOfShape[shape];
        MemorySegment.copy(source.frame(), 0, frame, bodyAt, source.bodyBytes(0)); // the texts come with the places
        MemorySegment.copy(source.frame(), source.lanesOf(0), frame, lanes, LANES_BYTES);
        frame.set(LE.INT, lanes + (long) RowPage.LANES_BODY, bodyAt);
      }
      final int from = shapeInFragment[shape];
      writeShape(shape, ShapeStore.firstLongOf(shapesOfTable[numberOfShape[shape]]), values, lanes, bodyAt);
      if (sourcesAt != valuesAt) {
        frame.set(LE.CHAR, sourcesAt + (long) shape * Character.BYTES, (char) from);
      }
      if (hashesAt != RowPage.NO_HASHES) {
        final long hashes = source.hasHashes()
            ? source.placeOfHashes(from)
            : 0;
        frame.set(LE.LONG, hashesAt + (long) shape * Long.BYTES, hashes == 0
            ? 0
            : hashes + bodyAt);
      }
      values += valueBytes(source, from);
    }
  }

  /**
   * Divide the frame, and return how many bytes are in use.
   *
   * @param sources for how many shapes the page says which one of their body they are
   * @param hashes whether a body has node hashes
   */
  private int place(final int bodies, final int fragments, final int values, final int sources,
      final boolean hashes) {
    blocksAt = bodies;
    blockShift = runs > ROWS_OF_LARGE_BLOCKS
        ? 5
        : 6;
    lanesAt = RowPage.lanesBehind(blocksAt, blockShift);
    shapesAt = lanesAt + fragments * LANES_BYTES;
    sourcesAt = shapesAt + (shapes + 1) * SHAPE_BYTES;
    valuesAt = sourcesAt + (sources * Character.BYTES + VALUE_BYTES - 1 & -VALUE_BYTES);
    runsAt = valuesAt + values * VALUE_BYTES;
    int elsewhere = 0;
    for (int block = 0; block < RowRecords.SLOTS >>> blockShift; block++) {
      final int here = Long.bitCount(startsOf(block));
      if (here > RUNS_IN_BLOCK) {
        elsewhere += here + 1;
      }
    }
    int end = runsAt + elsewhere * Long.BYTES;
    hashesAt = RowPage.NO_HASHES;
    if (hashes) {
      hashesAt = end;
      end += shapes * Long.BYTES;
    }
    labelsAt = RowPage.NO_LABELS;
    if (stepsOfShapes != 0) {
      labelsAt = end;
      stepsAt = end + shapes * Long.BYTES + fragments * RowPage.LABELS_BYTES;
      end = stepsAt + (stepsOfShapes * Integer.BYTES + Long.BYTES - 1 & -Long.BYTES);
    }
    return end;
  }

  /** Write what a reader needs for the labels of the page that is being opened. */
  private void writeLabels() {
    final int labels = labelsAt + shapes * Long.BYTES;
    directory.writeLabels(frame, labels);
    frame.set(LE.INT, labels + (long) RowPage.LABELS_BODY, 0);
    for (int shape = 0; shape < shapes; shape++) {
      frame.set(LE.LONG, labelsAt + (long) shape * Long.BYTES,
          stepsAt + directory.firstStep[shape] * (long) Integer.BYTES | (long) labels << Integer.SIZE);
    }
    MemorySegment.copy(directory.steps, 0, frame, LE.INT, stepsAt, stepsOfShapes);
  }

  private int recordsOfShapes(final long[] shapesOfTable) {
    int records = 0;
    for (int shape = 0; shape < shapes; shape++) {
      records += ShapeStore.recordsOf(shapesOfTable[numberOfShape[shape]]);
    }
    return records;
  }

  /** Copy what the fragments have for their labels. A fragment without labels says 0 for its shapes. */
  private void copyLabels(final List<RowPage> fragments, final long[] shapesOfTable) {
    int bodyAt = 0;
    int labels = labelsAt + shapes * Long.BYTES;
    int steps = stepsAt;
    int fragment = NOT_USED;
    for (int shape = 0; shape < shapes; shape++) {
      final RowPage source = fragments.get(fragmentOfShape[shape]);
      if (fragmentOfShape[shape] != fragment) {
        if (fragment != NOT_USED) {
          bodyAt += aligned(fragments.get(fragment).heldBytes(0));
          labels += RowPage.LABELS_BYTES;
        }
        fragment = fragmentOfShape[shape];
        if (source.hasLabels()) {
          final long places = source.placeOfLabels(0); // it has one body, so one place for all of its shapes
          MemorySegment.copy(source.frame(), places >>> Integer.SIZE, frame, labels, RowPage.LABELS_BYTES);
          frame.set(LE.INT, labels + (long) RowPage.LABELS_BODY, bodyAt);
        }
      }
      long places = 0;
      if (source.hasLabels()) {
        final int bytes = ShapeStore.recordsOf(shapesOfTable[numberOfShape[shape]]) * Integer.BYTES;
        MemorySegment.copy(source.frame(), (int) source.placeOfLabels(shapeInFragment[shape]), frame, steps, bytes);
        places = steps | (long) labels << Integer.SIZE;
        steps += bytes;
      }
      frame.set(LE.LONG, labelsAt + (long) shape * Long.BYTES, places);
    }
  }

  private long startsOf(final int block) {
    final long word = starts[block << blockShift >>> 6];
    return blockShift == 6
        ? word
        : (block & 1) == 0
            ? word & 0xFFFF_FFFFL
            : word & 0xFFFF_FFFF_0000_0000L;
  }

  /** Say in each run how many times it repeats behind itself, from the last run to the first. */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private void countRepeats() {
    long behind = 0;
    long repeats = 0;
    for (int word = WORDS - 1; word >= 0; word--) {
      for (long rest = starts[word]; rest != 0; rest &= ~Long.highestOneBit(rest)) {
        final int slot = (word << 6) + Long.SIZE - 1 - Long.numberOfLeadingZeros(rest);
        final long run = runAt[slot];
        final long one = 1L << RowPage.RUN_REPEATS_SHIFT;
        repeats = behind == run + RowPage.toNextRun(RowPage.last(run) - slot + 1) + one
            ? Math.min(repeats + 1, RowPage.THREE_BITS)
            : 0;
        runAt[slot] = run + repeats * one;
        behind = run;
      }
    }
  }

  private void writeBlocks() {
    countRepeats();
    long inFront = 0;
    int next = runsAt;
    for (int block = 0; block < RowRecords.SLOTS >>> blockShift; block++) {
      final long at = blocksAt + (long) block * BLOCK_BYTES;
      final long here = startsOf(block);
      frame.set(LE.LONG, at, here);
      final int count = Long.bitCount(here);
      long to = at + RowPage.BLOCK_RUNS;
      if (count > RUNS_IN_BLOCK) {
        frame.set(LE.LONG, at + RowPage.BLOCK_ELSEWHERE, next);
        to = next;
        next += (count + 1) * Long.BYTES;
      }
      frame.set(LE.LONG, to, inFront);
      for (long rest = here; rest != 0; rest &= rest - 1) {
        to += Long.BYTES;
        inFront = runAt[(block << blockShift & -Long.SIZE) + Long.numberOfTrailingZeros(rest)];
        frame.set(LE.LONG, to, inFront);
      }
    }
  }

  private void writeShape(final int shape, final int firstLong, final int values, final int lanes, final int bodyAt) {
    final long at = shapesAt + (long) shape * SHAPE_BYTES;
    frame.set(LE.INT, at, firstLong);
    frame.set(LE.INT, at + 4, values);
    frame.set(LE.INT, at + 8, lanes);
    frame.set(LE.INT, at + 12, bodyAt);
  }

  private void writeLanes(final int bodyBytes, final int textsEnd) {
    for (int lane = 0; lane < RowPageLayout.LANES; lane++) {
      final long at = lanesAt + (long) (lane < RowPageLayout.LINK_LANES
          ? lane * LANE_BYTES
          : RowPage.LANES_REVISIONS + (lane - RowPageLayout.LINK_LANES) * LANE_BYTES);
      frame.set(LE.LONG, at, directory.baseOfLane(lane));
      frame.set(LE.LONG, at + Long.BYTES, directory.placeOfLane(lane));
    }
    frame.set(LE.LONG, lanesAt + (long) RowPage.LANES_LISTED, directory.placeOfListed());
    frame.set(LE.INT, lanesAt + (long) RowPage.LANES_BODY, 0);
    frame.set(LE.INT, lanesAt + (long) RowPage.LANES_BODY_BYTES, bodyBytes);
    frame.set(LE.INT, lanesAt + (long) RowPage.LANES_TEXTS_END, textsEnd);
  }

  private RowPage page(final int used, final long pageKey, final ShapeTable table, final long[] entries,
      final int fragments) {
    final MemorySegment made = frame;
    frame = MemorySegment.NULL; // the page owns it
    return new RowPage(made, used, pageKey, table, entries, blocksAt, blockShift, fragments, shapesAt, shapes,
        sourcesAt == valuesAt
            ? RowPage.SHAPES_AS_IN_BODY
            : sourcesAt,
        hashesAt, labelsAt, slots);
  }
}
