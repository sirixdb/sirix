package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

/**
 * Where a reader stands in a {@link RowPage}: one record of one row, and everything that can be asked
 * of it. It is reused from record to record and belongs to one reader. What a row has once, its place
 * and its two revisions, is read when the reader enters the row; a move inside the row is an addition.
 *
 * <p>
 * The answers are read from the page, so they need the page to be open. Which of them a record has
 * depends on its kind; a link that a record does not have is -1.
 */
public final class RowRecord {

  private @Nullable RowPage page;
  private long[] entries = new long[0];
  // The part of the row that the page has.
  private int first;
  private int last = -1;
  private int rowSlot;
  private int rowEntry;
  private long rootKey;
  private int row;
  private int rank;
  private int values;
  private int lanes;
  private int body;
  private int previousRevision;
  private int lastModifiedRevision;
  // The record.
  private int slot;
  private int entry;
  private long nodeKey;

  /**
   * Go to the record of a slot.
   *
   * @return whether a row covers the slot. The record can be a removed marker, see {@link #kind()}.
   *         If none covers it, the reader stands where it stood
   */
  public boolean moveTo(final RowPage target, final int slot) {
    if (target != page || slot < first || slot > last) {
      final long run = target.run(slot);
      if (run >= 0) {
        return false;
      }
      enter(target, run);
    }
    final int distance = slot - rowSlot;
    this.slot = slot;
    entry = rowEntry + distance * ShapeEntry.LONGS;
    nodeKey = rootKey + distance;
    return true;
  }

  private void enter(final RowPage target, final long run) {
    // Nothing is known until all of it is: a damaged revision ends the call in between.
    page = null;
    final long shape = target.shapeAt(RowPage.shape(run));
    final long entryAndValues = target.word(shape);
    final long lanesAndBody = target.word(shape + Long.BYTES);
    entries = target.entries();
    rowEntry = (int) entryAndValues;
    values = (int) (entryAndValues >>> 32);
    lanes = (int) lanesAndBody;
    body = (int) (lanesAndBody >>> 32);
    rowSlot = RowPage.rowSlot(run);
    rootKey = target.firstKey() + rowSlot;
    row = RowPage.row(run);
    rank = RowPage.rank(run);
    if (ShapeEntry.kind(entries[rowEntry]) != RowRecordKinds.REMOVED) {
      previousRevision = target.revision(lanes, body, 0, row);
      lastModifiedRevision = target.revision(lanes, body, 1, row);
    }
    first = RowPage.first(run);
    last = RowPage.last(run);
    page = target;
  }

  /** Forget the page, so that it can be collected. */
  public void leave() {
    page = null;
    entries = new long[0];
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

  /** The record kind, that of a deleted node for a removed marker. */
  public int kind() {
    return ShapeEntry.kind(entries[entry + ShapeEntry.HEAD]);
  }

  /** Whether the row only says that the record was removed. */
  public boolean isRemoved() {
    return kind() == RowRecordKinds.REMOVED;
  }

  /** Whether the value of the record is in the overflow page of its slot, and with it the record. */
  public boolean hasOverflowValue() {
    return ValueClass.isOverflow(valueClass());
  }

  /** The class of the value, {@link ValueClass#NONE} for a kind without one. */
  public int valueClass() {
    return ShapeEntry.valueClass(entries[entry + ShapeEntry.HEAD]);
  }

  /** The path node key of a kind that has one. */
  public int pathNodeKey() {
    return ShapeEntry.pathNodeKey(entries[entry + ShapeEntry.HEAD]);
  }

  /** The name key of a kind that has one. */
  public int nameKey() {
    return ShapeEntry.nameKey(entries[entry + ShapeEntry.NAME]);
  }

  /** The previous revision; a removed marker has none. */
  public int previousRevision() {
    return previousRevision;
  }

  /** The revision of the last change; a removed marker has none. */
  public int lastModifiedRevision() {
    return lastModifiedRevision;
  }

  /** The node key of the parent. */
  public long parentKey() {
    final int stored = ShapeEntry.parent(entries[entry + ShapeEntry.NAME]);
    return stored > ShapeEntry.IN_LANE
        ? page().requireKey(nodeKey + stored)
        : farLink(stored, RowRecords.PARENT);
  }

  /** The node key of the right sibling. */
  public long rightSiblingKey() {
    final int stored = ShapeEntry.rightSibling(entries[entry + ShapeEntry.NAME]);
    return stored > ShapeEntry.IN_LANE
        ? page().requireKey(nodeKey + stored)
        : farLink(stored, RowRecords.RIGHT);
  }

  /** The node key of the left sibling. */
  public long leftSiblingKey() {
    final int stored = ShapeEntry.leftSibling(entries[entry + ShapeEntry.LINKS]);
    return stored > ShapeEntry.IN_LANE
        ? page().requireKey(nodeKey + stored)
        : farLink(stored, RowRecords.LEFT);
  }

  /** The node key of the first child. */
  public long firstChildKey() {
    final int stored = ShapeEntry.firstChild(entries[entry + ShapeEntry.LINKS]);
    return stored > ShapeEntry.IN_LANE
        ? page().requireKey(nodeKey + stored)
        : farLink(stored, RowRecords.FIRST);
  }

  /** The node key of the last child. */
  public long lastChildKey() {
    final int stored = ShapeEntry.lastChild(entries[entry + ShapeEntry.LINKS]);
    return stored > ShapeEntry.IN_LANE
        ? page().requireKey(nodeKey + stored)
        : farLink(stored, RowRecords.LAST);
  }

  private long farLink(final int stored, final int link) {
    return switch (stored) {
      case ShapeEntry.NONE -> RowRecords.NO_LINK;
      case ShapeEntry.LISTED -> page().requireKey(nodeKey + page().listed(lanes, body, slot, link));
      // The parent of the root is that of its siblings, too.
      default -> page().rootLink(lanes, body, link, row, rootKey);
    };
  }

  /** The number of children. */
  public long childCount() {
    final int stored = ShapeEntry.childCount(entries[entry + ShapeEntry.COUNTS]);
    return stored == ShapeEntry.COUNT_LISTED
        ? page().listed(lanes, body, slot, RowPageLayout.LISTED_CHILDREN)
        : stored;
  }

  /** The number of descendants, -1 in a resource that does not count them. */
  public long descendantCount() {
    final int stored = ShapeEntry.descendantCount(entries[entry + ShapeEntry.COUNTS]);
    return stored == ShapeEntry.COUNT_LISTED
        ? page().listed(lanes, body, slot, RowPageLayout.LISTED_DESCENDANTS)
        : stored == ShapeEntry.COUNT_ABSENT
            ? RowRecords.COUNT_ABSENT
            : stored;
  }

  /** Where the page has the value of the record, for its methods that read one. The record has a value. */
  public long valueReference() {
    final long head = entries[entry + ShapeEntry.HEAD];
    return RowPage.reference(ShapeEntry.valueClass(head), values + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES,
        body, rank);
  }

  /** The value of a boolean. */
  public boolean booleanValue() {
    return page().number(valueReference()) != 0;
  }
}
