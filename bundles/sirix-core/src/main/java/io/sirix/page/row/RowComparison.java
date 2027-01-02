/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;

/**
 * Whether two pages, one of rows and another of either form, have the same record at a slot (FMT-279,
 * rule 1): two revisions of one page, most of whose records did not change. Keeps its place in the
 * pages of rows, so slots are best asked for in their order. For one thread.
 */
public final class RowComparison {

  private final RowRecord left = new RowRecord();
  private final RowRecord right = new RowRecord();
  /** For records in the slotted form; made for the first, for most pages have the same form. */
  private @Nullable RowRecords slotted;
  // For numbers whose bytes a page does not have, made for the first.
  private @Nullable MemorySegment bytesOfLeft;
  private @Nullable MemorySegment bytesOfRight;

  /**
   * Compare all that the pages say of a record: what the bytes of a slotted record say of it.
   *
   * @return false also when one of the pages has no row for the slot, or has the value in an overflow
   *         page, and for every kind of XML: then the caller has to read the records
   */
  public boolean isSame(final RowPage before, final RowPage after, final int slot) {
    final int kind = left.moveTo(before, slot);
    if (kind <= 0 || kind == RowRecord.REMOVED || hasMore(kind) || kind != right.moveTo(after, slot)) {
      return false;
    }
    return left.nodeKey() == right.nodeKey() && left.pathNodeKey() == right.pathNodeKey()
        && left.nameKey() == right.nameKey() && left.previousRevision() == right.previousRevision()
        && left.lastModifiedRevision() == right.lastModifiedRevision() && left.parentKey() == right.parentKey()
        && left.leftSiblingKey() == right.leftSiblingKey() && left.rightSiblingKey() == right.rightSiblingKey()
        && left.firstChildKey() == right.firstChildKey() && left.lastChildKey() == right.lastChildKey()
        && left.childCount() == right.childCount() && left.descendantCount() == right.descendantCount()
        && left.hash() == right.hash() && left.hasSameLabel(right)
        && hasSameValue(before, after);
  }

  private boolean hasSameLabel(final RowRecords records) {
    if (records.anyLabel == 0 && !left.isOfLabelledPage()) {
      return true;
    }
    final byte[] label = left.label();
    final int length = records.anyLabel == 0
        ? 0
        : records.labelLength[0];
    return label == null
        ? length == 0
        : label.length == length && MemorySegment.mismatch(MemorySegment.ofArray(label), 0, length, records.labels,
            records.labelAt[0], records.labelAt[0] + length) < 0;
  }

  /** Whether a record has names or keys besides, which only records of XML have and nobody compares here. */
  private static boolean hasMore(final int kind) {
    return kind > 0 && RowRecordKinds.has(kind, RowRecordKinds.ONLY_XML);
  }

  /**
   * Compare a record of a row page with one of the same page in the slotted form. The writer chooses
   * the form of each page anew, so a page can have changed its form where few records changed.
   *
   * @param page the slotted page, which has a record in the slot
   * @return false also when the caller has to read the records, as for two row pages, and when the text
   *         of the slotted record is compressed
   */
  public boolean isSame(final RowPage rows, final MemorySegment page, final int slot) {
    final int kind = left.moveTo(rows, slot);
    RowRecords records = slotted;
    if (records == null) {
      records = slotted = new RowRecords();
    }
    // Without a row for the slot the kind is none of a record.
    if (kind == RowRecord.REMOVED || hasMore(kind) || !records.parse(page, rows.pageKey(), slot) || kind != records.kind[0]) {
      return false;
    }
    return left.pathNodeKey() == records.path[0] && left.nameKey() == records.name[0]
        && left.previousRevision() == records.previousRevision[0]
        && left.lastModifiedRevision() == records.lastRevision[0]
        && left.parentKey() == records.link[RowRecords.PARENT][0]
        && left.leftSiblingKey() == records.link[RowRecords.LEFT][0]
        && left.rightSiblingKey() == records.link[RowRecords.RIGHT][0]
        && left.firstChildKey() == records.link[RowRecords.FIRST][0]
        && left.lastChildKey() == records.link[RowRecords.LAST][0] && left.childCount() == records.children[0]
        && left.descendantCount() == records.descendants[0] && left.hash() == records.storedHash(0)
        && hasSameLabel(records) && hasSameValue(rows, records);
  }

  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private boolean hasSameValue(final RowPage rows, final RowRecords records) {
    final long reference = left.valueReference();
    final int valueClass = RowPage.classOf(reference);
    if (valueClass != records.valueClass[0] || ValueClass.isOverflow(valueClass)) {
      return false; // one value has one class
    }
    if (valueClass == ValueClass.NONE) {
      return true;
    }
    if (!ValueClass.isBytes(valueClass)) {
      return rows.number(reference) == records.number[0];
    }
    long text = rows.findText(reference);
    MemorySegment memory = rows.frame();
    if (text == PackedTexts.PACKED) {
      memory = bytesOfLeft = withRoom(bytesOfLeft);
      text = written(rows, reference, memory);
    }
    final int from = (int) text;
    final int length = (int) (text >>> 32);
    final long to = records.textAt[0];
    return length == records.textLength[0]
        && MemorySegment.mismatch(memory, from, from + length, records.texts, to, to + length) < 0;
  }

  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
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
    long old = before.findText(oldReference);
    MemorySegment oldMemory = before.frame();
    if (old == PackedTexts.PACKED) {
      oldMemory = bytesOfLeft = withRoom(bytesOfLeft);
      old = written(before, oldReference, oldMemory);
    }
    long found = after.findText(reference);
    MemorySegment memory = after.frame();
    if (found == PackedTexts.PACKED) {
      memory = bytesOfRight = withRoom(bytesOfRight);
      found = written(after, reference, memory);
    }
    final int from = (int) old;
    final int to = (int) found;
    final int length = (int) (old >>> 32);
    return length == (int) (found >>> 32)
        && MemorySegment.mismatch(oldMemory, from, from + length, memory, to, to + length) < 0;
  }

  private static MemorySegment withRoom(final @Nullable MemorySegment bytes) {
    return bytes == null
        ? MemorySegment.ofArray(new byte[DecimalBytes.MOST_LENGTH])
        : bytes;
  }

  /** Write the bytes of a packed number, and say where they are as {@link RowPage#findText} does. */
  private static long written(final RowPage page, final long reference, final MemorySegment target) {
    return (long) page.writePackedNumber(reference, (byte[]) target.heapBase().orElseThrow()) << 32;
  }
}
