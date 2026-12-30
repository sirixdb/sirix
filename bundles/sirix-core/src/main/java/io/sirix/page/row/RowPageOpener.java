package io.sirix.page.row;

import io.sirix.node.LE;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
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

  private static final ThreadLocal<RowPageOpener> SCRATCH = ThreadLocal.withInitial(RowPageOpener::new);

  private static final int WORDS = RowRecords.SLOTS >>> 6;
  /** With more rows than this a block has 32 slots and not 64. */
  private static final int ROWS_OF_LARGE_BLOCKS = 64;
  private static final int NOT_USED = -1;

  /** The largest body of a page (FMT-260). */
  public static final int MAX_BODY_BYTES = 262_080;
  /** So many bytes may the bodies of the fragments have together that {@link #merge} takes. */
  public static final int MAX_MERGED_BYTES = RowPage.MAX_FRAME_BYTES >>> 1;

  private final RowPageDirectory directory = new RowPageDirectory();
  private byte[] body = new byte[0];
  private byte[] texts = new byte[0];

  // The runs of the page that is being made, by their first slot.
  private final long[] starts = new long[WORDS];
  private final long[] runAt = new long[RowRecords.SLOTS];
  private int runs;
  private int slots;
  private int overflowValues;

  // The shapes that a merged page takes: the fragment and the shape there.
  private final int[] fragmentOfShape = new int[RowRecords.SLOTS];
  private final int[] shapeInFragment = new int[RowRecords.SLOTS];
  private final int[] mergedShape = new int[RowRecords.SLOTS];
  private int shapes;

  // Where the parts of the new page are.
  private MemorySegment frame = MemorySegment.NULL;
  private int blocksAt;
  private int blockShift;
  private int lanesAt;
  private int shapesAt;
  private int valuesAt;
  private int runsAt;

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
   * @param image has the body from its first byte on. The page takes it over, or gives it back to the
   *        allocator if it is too small for the table; if this method throws, it still belongs to the
   *        caller
   * @param bodyBytes the bytes of the body
   * @param pageKey the page key
   * @param table a shape table that has the shapes of the page
   * @throws io.sirix.exception.SirixIOException if the page is damaged, with what is wrong
   */
  public RowPage open(final MemorySegment image, final int bodyBytes, final long pageKey, final ShapeTable table) {
    body = ScratchBytes.withRoom(body, bodyBytes + Long.BYTES);
    MemorySegment.copy(image, ValueLayout.JAVA_BYTE, 0, body, 0, bodyBytes);
    directory.open(body, bodyBytes, pageKey, table);
    clear();
    for (int row = 0; row < directory.rows; row++) {
      final int first = directory.slotOfRow[row];
      final int shape = directory.shapeOfRow[row];
      addRun(run(first, first, first + directory.recordsOfShape[shape] - 1, shape, directory.rankOfRow[row], row));
      overflowValues += directory.overflowValues(shape);
    }
    shapes = directory.shapes;
    final int textsEnd = directory.placeTexts(bodyBytes);
    final int textBytes = textsEnd - bodyBytes;
    if (textBytes != 0) {
      texts = ScratchBytes.withRoom(texts, textBytes + Long.BYTES);
      directory.writeTexts(image, texts, bodyBytes);
    }
    final int used = place(aligned(textsEnd), 1, directory.columns.places);
    final boolean fits = used <= image.byteSize();
    frame = fits
        ? image
        : RowFrames.allocate(used);
    // Nothing from here on can fail: every check is made.
    if (!fits) {
      MemorySegment.copy(image, 0, frame, 0, bodyBytes);
      RowFrames.release(image);
    }
    MemorySegment.copy(texts, 0, frame, ValueLayout.JAVA_BYTE, bodyBytes, textBytes);
    writeLanes(bodyBytes, textsEnd);
    for (int shape = 0; shape < shapes; shape++) {
      writeShape(shape, directory.firstLongOfShape[shape],
          valuesAt + directory.columns.firstPlace[shape] * VALUE_BYTES, lanesAt, 0);
    }
    // A merge reads how many values a shape has from the shape behind it.
    writeShape(shapes, 0, valuesAt + directory.columns.places * VALUE_BYTES, lanesAt, 0);
    for (int place = 0; place < directory.columns.places; place++) {
      directory.writeValue(place, frame, valuesAt + (long) place * VALUE_BYTES);
    }
    writeBlocks();
    return page(used, pageKey, table, 1);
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
    for (int i = 0; i < fragments.size(); i++) {
      final RowPage fragment = fragments.get(i);
      if (fragment.pageKey() != pageKey || fragment.fragments() != 1) {
        throw new IllegalArgumentException("Row page " + fragment.pageKey() + " with " + fragment.fragments()
            + " fragments is no fragment of page " + pageKey);
      }
      final int before = runs;
      values += addLiveRuns(fragment, i, table.longs(), live);
      if (runs != before) {
        kept++;
        bytes += aligned(fragment.heldBytes(0));
      }
    }
    if (kept == 0) {
      return null;
    }
    if (bytes > MAX_MERGED_BYTES) {
      throw new IllegalArgumentException("The fragments of page " + pageKey + " have " + bytes + " bytes");
    }
    final int used = place((int) bytes, kept, values);
    frame = RowFrames.allocate(used);
    copyFragments(fragments);
    writeBlocks();
    return page(used, pageKey, table, kept);
  }

  private void clear() {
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
  private int addLiveRuns(final RowPage fragment, final int number, final int longsOfTable, final long[] live) {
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
        if ((int) fragment.word(fragment.shapeAt(shape)) >= longsOfTable) {
          throw fragment.damage("it has a shape that the shape table does not have");
        }
        fragmentOfShape[shapes] = number;
        shapeInFragment[shapes] = shape;
        mergedShape[shape] = shapes++;
        values += valueBytes(fragment, shape) / VALUE_BYTES;
      }
      int end = slot + 1;
      while (end <= RowPage.last(run) && isLive(live, number, end)) {
        end++;
      }
      addRun(run(RowPage.rowSlot(run), slot, end - 1, mergedShape[shape], RowPage.rank(run), RowPage.row(run)));
      slot = nextLive(live, number, end);
    }
    return values;
  }

  private static boolean isLive(final long[] live, final int fragment, final int slot) {
    return (live[fragment * WORDS + (slot >>> 6)] >>> slot & 1) != 0;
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

  private static int firstValue(final RowPage fragment, final int shape) {
    return (int) (fragment.word(fragment.shapeAt(shape)) >>> 32);
  }

  private static int valueBytes(final RowPage fragment, final int shape) {
    return firstValue(fragment, shape + 1) - firstValue(fragment, shape);
  }

  /** Copy bodies, lanes, shapes and values. The fragments with a run are those with a shape. */
  private void copyFragments(final List<RowPage> fragments) {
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
        MemorySegment.copy(source.frame(), 0, frame, bodyAt, source.heldBytes(0));
        MemorySegment.copy(source.frame(), source.lanesOf(0), frame, lanes, LANES_BYTES);
        frame.set(LE.INT, lanes + (long) RowPage.LANES_BODY, bodyAt);
      }
      final int from = shapeInFragment[shape];
      writeShape(shape, (int) source.word(source.shapeAt(from)), values, lanes, bodyAt);
      final int bytes = valueBytes(source, from);
      MemorySegment.copy(source.frame(), firstValue(source, from), frame, values, bytes);
      values += bytes;
    }
  }

  /** Divide the frame, and return how many bytes are in use. */
  private int place(final int bodies, final int fragments, final int values) {
    blocksAt = bodies;
    blockShift = runs > ROWS_OF_LARGE_BLOCKS
        ? 5
        : 6;
    lanesAt = blocksAt + (RowRecords.SLOTS >>> blockShift) * BLOCK_BYTES;
    shapesAt = lanesAt + fragments * LANES_BYTES;
    valuesAt = shapesAt + (shapes + 1) * SHAPE_BYTES;
    runsAt = valuesAt + values * VALUE_BYTES;
    int elsewhere = 0;
    for (int block = 0; block < RowRecords.SLOTS >>> blockShift; block++) {
      final int here = Long.bitCount(startsOf(block));
      if (here > RUNS_IN_BLOCK) {
        elsewhere += here + 1;
      }
    }
    return runsAt + elsewhere * Long.BYTES;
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

  private RowPage page(final int used, final long pageKey, final ShapeTable table, final int fragments) {
    final MemorySegment made = frame;
    frame = MemorySegment.NULL; // the page owns it
    return new RowPage(made, used, pageKey, table, blocksAt, blockShift, lanesAt, fragments, shapesAt, shapes, slots);
  }
}
