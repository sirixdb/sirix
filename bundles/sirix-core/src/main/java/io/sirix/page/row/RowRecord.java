package io.sirix.page.row;

import io.sirix.node.LE;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;

/**
 * Where a reader stands in a {@link RowPage}: one record of one row, and everything that can be asked
 * of it. It is reused from record to record and belongs to one reader. A move only finds the record, and
 * inside a row that is an addition; everything else is read from the page when somebody asks for it, so
 * the answers need the page to be open.
 *
 * <p>
 * Which answers a record has depends on its kind; a link that a record does not have is -1.
 */
public final class RowRecord {

  /** {@link #moveTo}: no row covers the slot. */
  public static final int NO_ROW = 0;
  /** {@link #moveTo}: the record was removed. */
  public static final int REMOVED = 5;
  /** {@link #moveTo}: the value of the record is in the overflow page of its slot, and with it the record. */
  public static final int OVERFLOW = -1;
  /** {@link #moveInRow}: the record was removed. So only a record has a positive answer. */
  public static final int GONE = -2;
  /** {@link #moveToRow}: the node key is not one of this page. */
  public static final int OTHER_PAGE = -3;

  private static final int NOT_READ = -1;
  /** The page has not written out a text for the row. */
  private static final long NOT_OF_ROWS = -1;
  private static final int ANY_ROW = -1;
  /** What a lookup reads at most: where rows start, where the runs are, the run, the shape. */
  private static final int LONGS_OF_LOOKUP = 4;

  private @Nullable RowPage page;
  private long[] entries = new long[0];
  // The slots of the row that the page has, as node keys.
  private long firstKey;
  private long keys;
  private long run;
  // The shape of the page of which the next three are, or NOT_READ. The reader has to go there only for some answers.
  private int shapeOfPlaces = NOT_READ;
  private int lanes;
  private int values;
  private int body;
  // Where the texts are that the page has written out for the rows of the shape, for the record of which the shape has
  // its first long there: the next row has the same.
  private int entryOfTexts = NOT_READ;
  private long textsOfRows;
  // Both revisions of the last row whose were read, with the lanes that have them and the row, or that it is any row:
  // a row has one pair for all of its records, and often a body has one for all of its rows.
  private long revisions;
  private int revisionLanes = NOT_READ;
  private int revisionRow;
  // The place behind the last listed value that was read, where the next one of the record is.
  private int behindListed;
  // The record, and the first long that its shape has for it.
  private int entry;
  private long nodeKey;
  private long head;

  /**
   * Go to the record of a slot if the page has it. If it does not, the reader stays where it is: what it
   * says of its record is still wanted when the move of a cursor finds nothing.
   *
   * @return the kind of the record, or {@link #NO_ROW}, {@link #REMOVED} or {@link #OVERFLOW}, and then
   *         the reader stands where it stood
   */
  public int moveTo(final RowPage target, final int slot) {
    final int found = moveToKey(target, target.firstKey + slot);
    return found == GONE
        ? REMOVED
        : found;
  }

  /**
   * {@link #moveTo} for a node key.
   *
   * @return the kind of the record, or {@link #NO_ROW}, {@link #GONE}, {@link #OVERFLOW} or {@link #OTHER_PAGE}, and
   *         then the reader stands where it stood
   */
  public int moveToKey(final RowPage target, final long key) {
    return target != page
        ? moveToRow(target, key)
        : isInRow(key)
            ? moveInRow(key)
            : isInNextRow(key)
                ? moveInNextRow(key)
                : moveToRow(target, key);
  }

  /** Whether a node key belongs to the row of the reader. It is false when the reader stands on no page. */
  public boolean isInRow(final long key) {
    return Long.compareUnsigned(key - firstKey, keys) < 0;
  }

  /**
   * Go to a record of the row of the reader, which is an addition: nothing is read from the page.
   *
   * @param key a node key that {@link #isInRow}
   * @return the kind of the record, or {@link #GONE} or {@link #OVERFLOW}, and then the reader stands where it stood
   */
  public int moveInRow(final long key) {
    RowFormDiagnostics.shapeLong();
    final int to = entry + (int) (key - nodeKey) * ShapeEntry.LONGS;
    final long found = entries[to];
    if ((found & ShapeEntry.BESIDE) != 0) {
      return beside(found);
    }
    entry = to;
    nodeKey = key;
    head = found;
    return ShapeEntry.kind(found);
  }

  /**
   * Whether a node key belongs to the row behind that of the reader, and that row is like this one: then the page has
   * said with this row all that there is to know of the other ({@link RowPage#RUN_REPEATS_SHIFT}).
   */
  public boolean isInNextRow(final long key) {
    return Long.compareUnsigned(key - firstKey - keys, keys) < 0 && (run >>> RowPage.RUN_REPEATS_SHIFT & RowPage.THREE_BITS) != 0;
  }

  /**
   * Go to a record of the row behind, which is an addition, too.
   *
   * @param key a node key that {@link #isInNextRow}
   * @return the kind of the record, or {@link #GONE} or {@link #OVERFLOW}, and then the reader stands where it stood
   */
  public int moveInNextRow(final long key) {
    RowFormDiagnostics.shapeLong();
    final int to = entry + (int) (key - nodeKey - keys) * ShapeEntry.LONGS;
    final long found = entries[to];
    if ((found & ShapeEntry.BESIDE) != 0) {
      return beside(found);
    }
    firstKey += keys;
    run += RowPage.toNextRun(keys);
    // The lanes and the values are those of the shape, and it is the same.
    entry = to;
    nodeKey = key;
    head = found;
    return ShapeEntry.kind(found);
  }

  /**
   * Go to a record of any row of a page. This is {@link RowPage#run} and {@link RowPage#entry} once more, but in one
   * piece: compiled apart, each of their loads would check the segment again.
   *
   * @return the kind of the record, or {@link #NO_ROW}, {@link #GONE}, {@link #OVERFLOW} or {@link #OTHER_PAGE}, and
   *         then the reader stands where it stood
   */
  public int moveToRow(final RowPage target, final long key) {
    final long keyOfPage = target.firstKey;
    final long inPage = key - keyOfPage;
    if (Long.compareUnsigned(inPage, RowRecords.SLOTS) >= 0) {
      return OTHER_PAGE;
    }
    RowFormDiagnostics.rowLookup();
    RowFormDiagnostics.shapeLong();
    RowFormDiagnostics.pageLongs(LONGS_OF_LOOKUP);
    final int slot = (int) inPage;
    final MemorySegment frame = target.frame;
    final long block = target.blocksAt + (long) (slot >>> target.blockShift) * RowPage.BLOCK_BYTES;
    final long starts = frame.get(LE.LONG, block);
    final long runs = Long.bitCount(starts) <= RowPage.RUNS_IN_BLOCK
        ? block + RowPage.BLOCK_RUNS
        : frame.get(LE.LONG, block + RowPage.BLOCK_ELSEWHERE);
    final long found = frame.get(LE.LONG, runs + (long) Long.bitCount(starts << ~slot) * Long.BYTES);
    final int last = (int) (found >>> RowPage.RUN_LAST_SHIFT) & RowPage.TEN_BITS;
    if (slot > last || found == 0) {
      return NO_ROW;
    }
    final int shape = (int) (found >>> RowPage.RUN_SHAPE_SHIFT) & RowPage.TEN_BITS;
    final int to = (int) frame.get(LE.LONG, target.shapesAt + (long) shape * RowPage.SHAPE_BYTES)
        + (slot - ((int) found & RowPage.TEN_BITS)) * ShapeEntry.LONGS;
    final long[] ofTable = target.entries;
    final long headFound = ofTable[to];
    if ((headFound & ShapeEntry.BESIDE) != 0) {
      return beside(headFound);
    }
    if (target != page) { // a look is cheaper than to store two references for each row
      target.requireValues();
      page = target;
      entries = ofTable;
      shapeOfPlaces = NOT_READ;
      revisionLanes = NOT_READ;
    }
    final int first = (int) (found >>> RowPage.RUN_FIRST_SHIFT) & RowPage.TEN_BITS;
    firstKey = keyOfPage + first;
    keys = last - first + 1;
    run = found;
    entry = to;
    nodeKey = key;
    head = headFound;
    return ShapeEntry.kind(headFound);
  }

  private static int beside(final long head) {
    return ShapeEntry.kind(head) == RowRecordKinds.REMOVED
        ? GONE
        : OVERFLOW;
  }

  /** Whether the reader stands on a record of this page. */
  public boolean isOn(final RowPage target) {
    return target == page;
  }

  /** Forget the page, which may be closed from now on. */
  public void leave() {
    page = null;
    keys = 0;
  }

  /** The page, after the places of the lanes, the values and the body of the row were read: once for rows of a shape. */
  private RowPage pageWithPlaces() {
    final RowPage current = page();
    final int shape = RowPage.shape(run);
    if (shape != shapeOfPlaces) {
      RowFormDiagnostics.pageLongs(2);
      final MemorySegment frame = current.frame;
      final long at = current.shapesAt + (long) shape * RowPage.SHAPE_BYTES;
      final long lanesAndBody = frame.get(LE.LONG, at + Long.BYTES);
      values = (int) (frame.get(LE.LONG, at) >>> 32);
      body = (int) (lanesAndBody >>> 32);
      lanes = (int) lanesAndBody;
      shapeOfPlaces = shape;
      entryOfTexts = NOT_READ;
    }
    return current;
  }

  /**
   * The reader of a record that a view was made of. A view reads the most of its record when somebody asks,
   * and by then the reader may stand on another record of the page.
   *
   * @throws IllegalStateException if the reader has left the page: a view does not outlive that
   */
  public RowRecord at(final long key) {
    return key == nodeKey && page != null
        ? this
        : again(key);
  }

  private RowRecord again(final long key) {
    final RowPage current = page();
    final RowRecord other = new RowRecord();
    if ((key & -RowRecords.SLOTS) == current.firstKey()) {
      other.moveTo(current, (int) key & RowRecords.SLOTS - 1);
    }
    if (other.page == null) { // it stands only on a record
      throw new IllegalStateException("The cursor has left the page of node " + key);
    }
    return other;
  }

  /** The page of the record. */
  public RowPage page() {
    final RowPage current = page;
    if (current == null) {
      throw new IllegalStateException("The reader stands on no row page");
    }
    return current;
  }

  /** Where the page has the row, for the methods of {@link RowPage} that a copy of the record asks later. */
  public long run() {
    return run;
  }

  /** The node key. */
  public long nodeKey() {
    return nodeKey;
  }

  /** The record kind. */
  public int kind() {
    return ShapeEntry.kind(head);
  }

  /** The path node key of a kind that has one. */
  public int pathNodeKey() {
    return ShapeEntry.pathNodeKey(head);
  }

  /** The name key of a kind that has one. */
  public int nameKey() {
    return ShapeEntry.nameKey(inShape(ShapeEntry.NAME));
  }

  /** The previous revision. */
  public int previousRevision() {
    return (int) revisions();
  }

  /** The revision of the last change. */
  public int lastModifiedRevision() {
    return (int) (revisions() >>> Integer.SIZE);
  }

  /** Both in one: {@link #previousRevision()} in the low half, {@link #lastModifiedRevision()} in the high one. */
  public long revisions() {
    final RowPage current = pageWithPlaces();
    final int row = RowPage.row(run);
    if (lanes != revisionLanes || revisionRow != ANY_ROW && revisionRow != row) {
      revisionLanes = NOT_READ; // until the page has given them: it may be damaged
      current.revisions(lanes, body, row, this);
    }
    return revisions;
  }

  /** What {@link RowPage#revisions} found for the row of the reader. */
  void revisionsFound(final int previous, final int last, final boolean ofEveryRow) {
    revisions = previous & 0xFFFF_FFFFL | (long) last << Integer.SIZE;
    revisionRow = ofEveryRow
        ? ANY_ROW
        : RowPage.row(run);
    revisionLanes = lanes;
  }

  /** The node key of the parent. */
  public long parentKey() {
    final int stored = ShapeEntry.parent(inShape(ShapeEntry.NAME));
    return stored > ShapeEntry.IN_LANE
        ? nodeKey + stored
        : farLink(stored, RowRecords.PARENT);
  }

  /** The node key of the right sibling. */
  public long rightSiblingKey() {
    final int stored = ShapeEntry.rightSibling(inShape(ShapeEntry.NAME));
    return stored > ShapeEntry.IN_LANE
        ? nodeKey + stored
        : farLink(stored, RowRecords.RIGHT);
  }

  /** The node key of the left sibling. */
  public long leftSiblingKey() {
    final int stored = ShapeEntry.leftSibling(inShape(ShapeEntry.LINKS));
    return stored > ShapeEntry.IN_LANE
        ? nodeKey + stored
        : farLink(stored, RowRecords.LEFT);
  }

  /** The node key of the first child. */
  public long firstChildKey() {
    final int stored = ShapeEntry.firstChild(inShape(ShapeEntry.LINKS));
    return stored > ShapeEntry.IN_LANE
        ? nodeKey + stored
        : farLink(stored, RowRecords.FIRST);
  }

  /** The node key of the last child. */
  public long lastChildKey() {
    final int stored = ShapeEntry.lastChild(inShape(ShapeEntry.LINKS));
    return stored > ShapeEntry.IN_LANE
        ? nodeKey + stored
        : farLink(stored, RowRecords.LAST);
  }

  private long inShape(final int which) {
    RowFormDiagnostics.shapeLong();
    return entries[entry + which];
  }

  private long listed(final int what) {
    final RowPage current = pageWithPlaces();
    return current.listed(lanes, body, (int) nodeKey & RowRecords.SLOTS - 1, what, behindListed, this);
  }

  /** Where {@link RowPage#listed} found the value that it gives. */
  void listedFound(final int place) {
    behindListed = place + 1;
  }

  private long farLink(final int stored, final int link) {
    return switch (stored) {
      case ShapeEntry.NONE -> RowRecords.NO_LINK;
      case ShapeEntry.LISTED -> nodeKey + listed(link);
      // The parent of the root is that of its siblings, too.
      default -> {
        final RowPage current = pageWithPlaces();
        yield current.rootLink(lanes, body, link, RowPage.row(run), current.firstKey() + RowPage.rowSlot(run));
      }
    };
  }

  /** The number of children. */
  public long childCount() {
    final int stored = ShapeEntry.childCount(inShape(ShapeEntry.COUNTS));
    return stored == ShapeEntry.COUNT_LISTED
        ? listed(RowPageLayout.LISTED_CHILDREN)
        : stored;
  }

  /** The number of descendants, -1 in a resource that does not count them. */
  public long descendantCount() {
    final int stored = ShapeEntry.descendantCount(inShape(ShapeEntry.COUNTS));
    return stored == ShapeEntry.COUNT_LISTED
        ? listed(RowPageLayout.LISTED_DESCENDANTS)
        : stored == ShapeEntry.COUNT_ABSENT
            ? RowRecords.COUNT_ABSENT
            : stored;
  }

  /** Where the page has the value of the record, for its methods that read one. The record has a value. */
  public long valueReference() {
    pageWithPlaces();
    return RowPage.reference(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run));
  }

  private int valueAt() {
    return values + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES;
  }

  /** The value of a boolean. */
  public boolean booleanValue() {
    return pageWithPlaces().number(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run)) != 0;
  }

  /** The value of a number, of the type it was stored with. */
  public Number numberValue() {
    return pageWithPlaces().numberValue(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run));
  }

  /**
   * Find a text that the page has written out for the row. This is the shortest way, and packed columns go it.
   *
   * @param current {@link #pageWithPlaces()}
   * @return the place and in the high 32 bits the length, or {@link #NOT_OF_ROWS}
   */
  private long findOfRow(final RowPage current) {
    if (entry != entryOfTexts) {
      final long where = current.word(valueAt() + Long.BYTES);
      if (!PackedTexts.isOfRows(where)) { // true for no other column, of whatever class
        return NOT_OF_ROWS;
      }
      textsOfRows = where + body; // the place is in the lowest bits, and no place of a page fills them
      entryOfTexts = entry;
    }
    return PackedTexts.findOfRow(current.frame, 0, textsOfRows, RowPage.rank(run));
  }

  /** The text of the record, as the bytes that were stored. */
  public byte[] text() {
    final RowPage current = pageWithPlaces();
    final long found = findOfRow(current);
    return found != NOT_OF_ROWS
        ? current.textOfPlace(found)
        : current.text(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run));
  }

  /**
   * Write the text of the record into an array.
   *
   * @return its length, or -1 - length when {@code target} has fewer bytes, and then nothing is written
   */
  public int copyText(final byte[] target) {
    final RowPage current = pageWithPlaces();
    final long found = findOfRow(current);
    return found != NOT_OF_ROWS
        ? current.copyTextOfPlace(found, target)
        : current.copyText(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run), target);
  }

  /** Whether the text of the record is this one, as {@link RowPage#isText}. */
  public boolean isText(final byte[] expected) {
    final RowPage current = pageWithPlaces();
    final long found = findOfRow(current);
    return found != NOT_OF_ROWS
        ? current.isTextOfPlace(found, expected)
        : current.isText(ShapeEntry.valueClass(head), valueAt(), body, RowPage.rank(run), expected);
  }

  /** Whether the text of the record is stored as a time, and so has ASCII characters only. */
  public boolean isTimeText() {
    return ShapeEntry.valueClass(head) != ValueClass.TEXT;
  }
}
