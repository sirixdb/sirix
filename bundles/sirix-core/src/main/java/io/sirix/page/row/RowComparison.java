/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;

/**
 * Whether two row pages have the same record at a slot (FMT-274, rule 1): two revisions of one
 * page, most of whose records did not change. Keeps its place in both pages, so slots are best
 * asked for in their order. For one thread.
 */
public final class RowComparison {

  private final RowRecord left = new RowRecord();
  private final RowRecord right = new RowRecord();

  /**
   * Compare all that the pages say of a record: what the bytes of a slotted record say of it.
   *
   * @return false also when one of the pages has no row for the slot, or has the value in an overflow
   *         page: then the caller has to read the records
   */
  public boolean isSame(final RowPage before, final RowPage after, final int slot) {
    final int kind = left.moveTo(before, slot);
    if (kind <= 0 || kind == RowRecord.REMOVED || kind != right.moveTo(after, slot)) {
      return false;
    }
    return left.nodeKey() == right.nodeKey() && left.pathNodeKey() == right.pathNodeKey()
        && left.nameKey() == right.nameKey() && left.previousRevision() == right.previousRevision()
        && left.lastModifiedRevision() == right.lastModifiedRevision() && left.parentKey() == right.parentKey()
        && left.leftSiblingKey() == right.leftSiblingKey() && left.rightSiblingKey() == right.rightSiblingKey()
        && left.firstChildKey() == right.firstChildKey() && left.lastChildKey() == right.lastChildKey()
        && left.childCount() == right.childCount() && left.descendantCount() == right.descendantCount()
        && hasSameValue(before, after);
  }

  private boolean hasSameValue(final RowPage before, final RowPage after) {
    final long oldReference = left.valueReference();
    final long reference = right.valueReference();
    final int valueClass = RowPage.classOf(oldReference);
    if (valueClass != RowPage.classOf(reference)) {
      return false; // one value has one class
    }
    if (valueClass == ValueClass.NONE) {
      return true;
    }
    if (!ValueClass.isBytes(valueClass)) {
      return before.number(oldReference) == after.number(reference);
    }
    final long old = before.findText(oldReference);
    final long found = after.findText(reference);
    final int from = (int) old;
    final int to = (int) found;
    final int length = (int) (old >>> 32);
    return length == (int) (found >>> 32)
        && MemorySegment.mismatch(before.frame(), from, from + length, after.frame(), to, to + length) < 0;
  }
}
