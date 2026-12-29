package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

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

  private @Nullable RowPage page;
  private long[] entries = new long[0];
  // The row, and which of its slots the page has.
  private long run;
  private int first;
  private int last = -1;
  private int rowSlot;
  private int rowEntry;
  private int values;
  private int lanes;
  private int body;
  // The record, and three of the four longs that its shape has for it.
  private int entry;
  private long nodeKey;
  private long head;
  private long names;
  private long links;

  /**
   * Go to the record of a slot if the page has it. If it does not, the reader stays where it is: what it
   * says of its record is still wanted when the move of a cursor finds nothing.
   *
   * @return the kind of the record, or {@link #NO_ROW}, {@link #REMOVED} or {@link #OVERFLOW}, and then
   *         the reader stands where it stood
   */
  public int moveTo(final RowPage target, final int slot) {
    if (target != page || slot < first || slot > last) {
      return enter(target, slot);
    }
    final int to = rowEntry + (slot - rowSlot) * ShapeEntry.LONGS;
    final long found = entries[to];
    if (ValueClass.isOverflow(ShapeEntry.valueClass(found))) {
      return OVERFLOW;
    }
    return stand(target, slot, to, found);
  }

  private int enter(final RowPage target, final int slot) {
    final long found = target.run(slot);
    if (found >= 0) {
      return NO_ROW;
    }
    final long shape = target.shapeAt(RowPage.shape(found));
    final long entryAndValues = target.word(shape);
    final int slotOfRow = RowPage.rowSlot(found);
    final int to = (int) entryAndValues + (slot - slotOfRow) * ShapeEntry.LONGS;
    final long[] ofTable = target.entries();
    final long headFound = ofTable[to];
    final int kind = ShapeEntry.kind(headFound);
    if (kind == REMOVED) {
      return REMOVED;
    }
    if (ValueClass.isOverflow(ShapeEntry.valueClass(headFound))) {
      return OVERFLOW;
    }
    final long lanesAndBody = target.word(shape + Long.BYTES);
    page = target;
    entries = ofTable;
    run = found;
    first = RowPage.first(found);
    last = RowPage.last(found);
    rowSlot = slotOfRow;
    rowEntry = (int) entryAndValues;
    values = (int) (entryAndValues >>> 32);
    lanes = (int) lanesAndBody;
    body = (int) (lanesAndBody >>> 32);
    return stand(target, slot, to, headFound);
  }

  private int stand(final RowPage target, final int slot, final int to, final long found) {
    entry = to;
    nodeKey = target.firstKey() + slot;
    head = found;
    names = entries[to + ShapeEntry.NAME];
    links = entries[to + ShapeEntry.LINKS];
    return ShapeEntry.kind(found);
  }

  /**
   * The reader of a record that a view was made of. A view reads the most of its record when somebody asks,
   * and by then the reader may stand on another record of the page.
   *
   * @throws IllegalStateException if the reader has left the page: a view does not outlive that
   */
  public RowRecord at(final long key) {
    return key == nodeKey
        ? this
        : again(key);
  }

  private RowRecord again(final long key) {
    final RowPage current = page();
    final RowRecord other = new RowRecord();
    if ((key & -RowRecords.SLOTS) != current.firstKey() || other.moveTo(current, (int) key & RowRecords.SLOTS - 1) <= 0) {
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

  /** The node key. */
  public long nodeKey() {
    return nodeKey;
  }

  /** The record kind. */
  public int kind() {
    return ShapeEntry.kind(head);
  }

  /** The class of the value, {@link ValueClass#NONE} for a kind without one. */
  public int valueClass() {
    return ShapeEntry.valueClass(head);
  }

  /** The path node key of a kind that has one. */
  public int pathNodeKey() {
    return ShapeEntry.pathNodeKey(head);
  }

  /** The name key of a kind that has one. */
  public int nameKey() {
    return ShapeEntry.nameKey(names);
  }

  /** The previous revision. */
  public int previousRevision() {
    return page().revision(lanes, body, 0, RowPage.row(run));
  }

  /** The revision of the last change. */
  public int lastModifiedRevision() {
    return page().revision(lanes, body, 1, RowPage.row(run));
  }

  /** The node key of the parent. */
  public long parentKey() {
    final int stored = ShapeEntry.parent(names);
    return stored > ShapeEntry.IN_LANE
        ? key(nodeKey + stored)
        : farLink(stored, RowRecords.PARENT);
  }

  /** The node key of the right sibling. */
  public long rightSiblingKey() {
    final int stored = ShapeEntry.rightSibling(names);
    return stored > ShapeEntry.IN_LANE
        ? key(nodeKey + stored)
        : farLink(stored, RowRecords.RIGHT);
  }

  /** The node key of the left sibling. */
  public long leftSiblingKey() {
    final int stored = ShapeEntry.leftSibling(links);
    return stored > ShapeEntry.IN_LANE
        ? key(nodeKey + stored)
        : farLink(stored, RowRecords.LEFT);
  }

  /** The node key of the first child. */
  public long firstChildKey() {
    final int stored = ShapeEntry.firstChild(links);
    return stored > ShapeEntry.IN_LANE
        ? key(nodeKey + stored)
        : farLink(stored, RowRecords.FIRST);
  }

  /** The node key of the last child. */
  public long lastChildKey() {
    final int stored = ShapeEntry.lastChild(links);
    return stored > ShapeEntry.IN_LANE
        ? key(nodeKey + stored)
        : farLink(stored, RowRecords.LAST);
  }

  private long key(final long target) {
    return target >= 0
        ? target
        : page().requireKey(target);
  }

  private int slot() {
    return (int) nodeKey & RowRecords.SLOTS - 1;
  }

  private long farLink(final int stored, final int link) {
    return switch (stored) {
      case ShapeEntry.NONE -> RowRecords.NO_LINK;
      case ShapeEntry.LISTED -> key(nodeKey + page().listed(lanes, body, slot(), link));
      // The parent of the root is that of its siblings, too.
      default -> page().rootLink(lanes, body, link, RowPage.row(run), page().firstKey() + rowSlot);
    };
  }

  /** The number of children. */
  public long childCount() {
    final int stored = ShapeEntry.childCount(entries[entry + ShapeEntry.COUNTS]);
    return stored == ShapeEntry.COUNT_LISTED
        ? page().listed(lanes, body, slot(), RowPageLayout.LISTED_CHILDREN)
        : stored;
  }

  /** The number of descendants, -1 in a resource that does not count them. */
  public long descendantCount() {
    final int stored = ShapeEntry.descendantCount(entries[entry + ShapeEntry.COUNTS]);
    return stored == ShapeEntry.COUNT_LISTED
        ? page().listed(lanes, body, slot(), RowPageLayout.LISTED_DESCENDANTS)
        : stored == ShapeEntry.COUNT_ABSENT
            ? RowRecords.COUNT_ABSENT
            : stored;
  }

  /** Where the page has the value of the record, for its methods that read one. The record has a value. */
  public long valueReference() {
    return RowPage.reference(ShapeEntry.valueClass(head), values + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES,
        body, RowPage.rank(run));
  }

  /** The value of a boolean. */
  public boolean booleanValue() {
    return page().number(valueReference()) != 0;
  }
}
