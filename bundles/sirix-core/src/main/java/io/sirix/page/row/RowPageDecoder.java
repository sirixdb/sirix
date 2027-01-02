/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.sirix.page.row.RowRecordKinds.REMOVED;
import static io.sirix.page.row.RowRecords.FIRST;
import static io.sirix.page.row.RowRecords.LAST;
import static io.sirix.page.row.RowRecords.LEFT;
import static io.sirix.page.row.RowRecords.PARENT;
import static io.sirix.page.row.RowRecords.RIGHT;

/**
 * Gives the records of a row page back as the images that the slotted form has (FMT-260): for the
 * first change of a page, for a page tool, and as the reference that a reader in place is compared
 * with. It keeps its memory between pages and belongs to one thread.
 */
public final class RowPageDecoder {

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RowPageDecoder> SCRATCH = ThreadLocal.withInitial(RowPageDecoder::new);

  final RowPageDirectory directory = new RowPageDirectory();
  final RowRecords records = new RowRecords();
  private int nextListed;
  /** The body and behind it the texts that it has packed, for a page with such ones. */
  private final RowBytes unpacked = new RowBytes(0);
  /** The labels of all records, one behind the other. */
  private final RowBytes labels = new RowBytes(0);
  private MemorySegment labelMemory = MemorySegment.ofArray(labels.bytes);
  private final byte[] oneText = new byte[Math.max(PackedLetters.MOST_LENGTH, WholeNumberText.MOST_LENGTH) + Long.BYTES];
  /** The array of the texts, made again only for another array. */
  private MemorySegment source = MemorySegment.NULL;
  private byte @Nullable [] arrayOfSource;
  /** The same for a body that comes in an array. */
  private MemorySegment bodyInArray = MemorySegment.NULL;
  private byte @Nullable [] arrayOfBody;

  private RowPageDecoder() {}

  /** The decoder of this thread. The records of a page are valid until the next page is decoded. */
  public static RowPageDecoder current() {
    return SCRATCH.get();
  }

  /**
   * Decode and check every record of a page.
   *
   * @param body the body, and nothing in front of it. It is copied when it has less than eight bytes behind it
   * @param length the bytes of the body
   * @param pageKey the page key, for the node keys and for messages
   * @param table a shape table that has every shape of the page
   * @throws io.sirix.exception.SirixIOException if the page is damaged, with what is wrong
   */
  public void decode(final byte[] body, final int length, final long pageKey, final ShapeTable table) {
    final byte[] whole = body.length - length < Long.BYTES
        ? Arrays.copyOf(body, length + Long.BYTES)
        : body;
    if (arrayOfBody != whole) {
      arrayOfBody = whole;
      bodyInArray = MemorySegment.ofArray(whole);
    }
    decode(bodyInArray, 0, length, pageKey, table, whole);
  }

  /**
   * Decode every record of a body of a page that the caller holds.
   *
   * @param copy gets the body, with its texts, as the records are read when the page may be gone; eight bytes longer
   */
  public void decode(final RowPage page, final int fragment, final byte[] copy) {
    page.copyBody(fragment, copy);
    decode(page.frame(), page.bodyAt(fragment), page.bodyBytes(fragment), page.pageKey(), page.shapes(), copy);
  }

  private void decode(final MemorySegment memory, final long from, final int length, final long pageKey,
      final ShapeTable table, final byte[] body) {
    records.count = 0;
    records.startPage();
    directory.open(memory, from, length, pageKey, table);
    records.firstKey = directory.firstKey;
    byte[] texts = body;
    if (directory.bytesOfPacked != 0) {
      unpacked.size = 0;
      unpacked.reserve(length + (long) directory.bytesOfPacked);
      unpacked.appendBytes(body, 0, length);
      texts = unpacked.bytes;
    }
    records.textArray = texts;
    if (arrayOfSource != texts) {
      arrayOfSource = texts;
      source = MemorySegment.ofArray(texts);
    }
    for (int shape = 0; shape < directory.shapes; shape++) {
      directory.placeValues(shape, RowPageDirectory.ALL_PLACES);
    }
    directory.readNumbers();
    nextListed = 0;
    for (int row = 0; row < directory.rows; row++) {
      decodeRow(row);
    }
    if (directory.hasLabels()) {
      decodeLabels();
    }
    if (directory.hasHashes()) {
      decodeHashes();
    }
  }

  private void decodeLabels() {
    labels.size = 0;
    int recordIndex = 0;
    for (int row = 0; row < directory.rows; row++) {
      final int first = recordIndex;
      final int step = directory.firstStep[directory.shapeOfRow[row]];
      for (int place = 0; place < directory.recordsOfShape[directory.shapeOfRow[row]]; place++, recordIndex++) {
        decodeLabel(row, first, recordIndex, directory.steps[step + place]);
      }
    }
    records.labelStep = directory.labelStep();
    records.beside = directory.labelsBeside();
    if (labelMemory.byteSize() != labels.bytes.length) {
      labelMemory = MemorySegment.ofArray(labels.bytes);
    }
    records.labels = labelMemory;
  }

  /** Put the label of a record behind those of the records in front of it, one of which is its parent if the row has that. */
  private void decodeLabel(final int row, final int first, final int recordIndex, final int step) {
    final int start = labels.size;
    records.labelAt[recordIndex] = start;
    final int parent = step >>> RowLabels.STEP_PARENT_SHIFT & RowLabels.STEP_PARENT;
    final int inFront = step & RowLabels.STEP_COUNT;
    long division = RowLabels.NO_DIVISION;
    if (parent != 0) {
      final int length = records.labelLength[first + parent - 1];
      labels.reserve(length + 1L + RowLabels.MOST_BYTES_OF_DIVISION);
      labels.appendBytes(labels.bytes, (int) records.labelAt[first + parent - 1], length);
      final int sort = step >>> RowLabels.STEP_SORT_SHIFT & RowLabels.STEP_SORT;
      if (sort != RowLabels.CHILD) {
        labels.append(RowLabels.byteOf(sort), 1);
      }
      division = RowLabels.division(inFront, directory.labelStep());
    } else if ((step & RowLabels.STEP_NO_LABEL) == 0) {
      final int length = directory.prefixLength(row);
      labels.reserve(length + (long) RowLabels.MOST_BYTES_OF_DIVISION);
      directory.copyPrefix(row, labels.bytes, start);
      labels.size += length;
      division = directory.lastDivision(row) + (long) inFront * directory.labelStep();
    }
    if (division != RowLabels.NO_DIVISION) {
      labels.size += RowLabels.bytesOf((int) division);
      RowLabels.writeInFront(labels.bytes, labels.size, (int) division);
    }
    records.labelLength[recordIndex] = labels.size - start;
    records.anyLabel |= labels.size - start;
  }

  private void decodeHashes() {
    int recordIndex = 0;
    for (int row = 0; row < directory.rows; row++) {
      final int shape = directory.shapeOfRow[row];
      int entry = directory.firstLongOfShape[shape];
      for (int i = 0; i < directory.recordsOfShape[shape]; i++, entry += ShapeEntry.LONGS, recordIndex++) {
        if (RowRecordKinds.has(records.kind[recordIndex], RowRecordKinds.HASH)) {
          final long hash = directory.hash(row, entry);
          records.hash[recordIndex] = hash;
          records.anyHash |= hash;
        }
      }
    }
  }

  private void decodeRow(final int row) {
    final int shape = directory.shapeOfRow[row];
    final int rank = directory.rankOfRow[row];
    final int first = records.count;
    int entry = directory.firstLongOfShape[shape];
    int place = directory.columns.firstPlace[shape];
    final boolean removed = ShapeEntry.kind(directory.entries[entry]) == REMOVED;
    final int previousRevision = removed
        ? 0
        : directory.revision(0, row);
    final int lastRevision = removed
        ? 0
        : directory.revision(1, row);
    for (int i = 0; i < directory.recordsOfShape[shape]; i++, entry += ShapeEntry.LONGS) {
      final int recordIndex = records.count++;
      final long head = directory.entries[entry + ShapeEntry.HEAD];
      records.slot[recordIndex] = directory.slotOfRow[row] + i;
      final int kind = ShapeEntry.kind(head);
      records.kind[recordIndex] = kind;
      records.path[recordIndex] = ShapeEntry.pathNodeKey(head);
      records.name[recordIndex] = ShapeEntry.nameKey(directory.entries[entry + ShapeEntry.NAME]);
      records.previousRevision[recordIndex] = previousRevision;
      records.lastRevision[recordIndex] = lastRevision;
      decodeLinks(row, first, recordIndex, entry);
      if (RowRecordKinds.isQualified(kind)) {
        decodeName(recordIndex, entry);
      }
      final int valueClass = ShapeEntry.valueClass(head);
      records.valueClass[recordIndex] = valueClass;
      if (valueClass != ValueClass.NONE) {
        decodeValue(recordIndex, valueClass, place++, rank);
      }
    }
  }

  private void decodeLinks(final int row, final int first, final int recordIndex, final int entry) {
    final long name = directory.entries[entry + ShapeEntry.NAME];
    final long links = directory.entries[entry + ShapeEntry.LINKS];
    final long counts = directory.entries[entry + ShapeEntry.COUNTS];
    // In the order of the list.
    if (recordIndex == first) {
      for (int lane = PARENT; lane <= LEFT; lane++) {
        records.link[lane][recordIndex] = directory.link(lane, row);
      }
    } else {
      records.link[PARENT][recordIndex] = ShapeEntry.parent(name) == ShapeEntry.AS_ROOT
          ? records.link[PARENT][first]
          : link(recordIndex, ShapeEntry.parent(name));
      records.link[RIGHT][recordIndex] = link(recordIndex, ShapeEntry.rightSibling(name));
      records.link[LEFT][recordIndex] = link(recordIndex, ShapeEntry.leftSibling(links));
    }
    records.link[FIRST][recordIndex] = link(recordIndex, ShapeEntry.firstChild(links));
    records.link[LAST][recordIndex] = link(recordIndex, ShapeEntry.lastChild(links));
    records.children[recordIndex] = count(ShapeEntry.childCount(counts));
    records.descendants[recordIndex] = ShapeEntry.descendantCount(counts) == ShapeEntry.COUNT_ABSENT
        ? RowRecords.COUNT_ABSENT
        : count(ShapeEntry.descendantCount(counts));
  }

  private void decodeName(final int recordIndex, final int entry) {
    final long[] entries = directory.entries;
    final QualifiedRecords names = records.qualified();
    names.start(recordIndex, ShapeExtension.prefixKey(entries, entry), ShapeExtension.uriKey(entries, entry));
    final int namespaces = ShapeExtension.namespaces(entries, entry);
    final int attributes = ShapeExtension.attributes(entries, entry);
    final int first = names.add(recordIndex, namespaces, attributes);
    records.makeRoomForKeys(namespaces + attributes);
    for (int index = 0; index < namespaces + attributes; index++) {
      names.keys[first + index] = link(recordIndex, ShapeExtension.key(entries, entry, index));
    }
  }

  private long link(final int recordIndex, final int stored) {
    if (stored == ShapeEntry.NONE) {
      return RowRecords.NO_LINK;
    }
    return records.key(recordIndex) + (stored == ShapeEntry.LISTED
        ? directory.listedValue(nextListed++)
        : stored);
  }

  private long count(final int stored) {
    return stored == ShapeEntry.COUNT_LISTED
        ? directory.listedValue(nextListed++)
        : stored;
  }

  private void decodeValue(final int recordIndex, final int valueClass, final int place, final int rank) {
    if (ValueClass.isOverflow(valueClass)) {
      return;
    }
    if (!ValueClass.isBytes(valueClass)) {
      records.number[recordIndex] = directory.number(place, rank);
      return;
    }
    if (directory.isPacked(place)) {
      final int length = directory.writePacked(place, rank, oneText);
      records.textAt[recordIndex] = unpacked.size;
      records.textLength[recordIndex] = length;
      unpacked.appendBytes(oneText, 0, length);
      return;
    }
    directory.findText(place, rank);
    records.textAt[recordIndex] = directory.textAt;
    records.textLength[recordIndex] = directory.textLength;
    if (valueClass == ValueClass.NUMBER_BYTES
        && !RowRecords.isNumberOfBytes(source, directory.textAt, directory.textLength)) {
      throw directory.damage(RowRecords.NOT_ONE_NUMBER);
    }
  }

  /** The labels of the records without a row, {@code null} if there are none. */
  public @Nullable LabelsBesideRows labelsBeside() {
    return directory.labelsBeside();
  }

  /** The number of records, removed markers included. */
  public int records() {
    return records.count;
  }

  /** The slot of a record; the slots ascend. */
  public int slot(final int recordIndex) {
    return records.slot[recordIndex];
  }

  /** The kind of a record as the slot directory has it: 0 for a removed marker. */
  public int directoryKind(final int recordIndex) {
    return records.directoryKind(recordIndex);
  }

  /** Whether the value of a record is in its overflow page. */
  public boolean hasOverflowValue(final int recordIndex) {
    return ValueClass.isOverflow(records.valueClass[recordIndex]);
  }

  /** The bytes of the label of a record, 0 if it has none. */
  public int labelLength(final int recordIndex) {
    return records.anyLabel == 0
        ? 0
        : records.labelLength[recordIndex];
  }

  /** Copy the label of a record, which has one. */
  public void copyLabel(final int recordIndex, final byte[] target, final int to) {
    System.arraycopy(labels.bytes, (int) records.labelAt[recordIndex], target, to, records.labelLength[recordIndex]);
  }

  /** So many bytes suffice for {@link #writeRecord}. */
  public int maxBytes(final int recordIndex) {
    return records.maxBytes(recordIndex);
  }

  /**
   * Write the image of a record as the slotted form has it.
   *
   * @param target gets the image from index 0 on
   * @return the length of the image
   */
  public int writeRecord(final int recordIndex, final byte[] target) {
    return records.write(recordIndex, target);
  }
}
