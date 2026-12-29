/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowPageLayout.laneBytes;

/**
 * One stored row page for the measurement of docs/ENCODING_GAP.md: which bytes of its body belong to what,
 * the values of its columns, and its body encoded again with other texts. It reads the
 * descriptors by itself and stops when its parts do not add up to the body.
 */
final class GapPage {

  /** The parts of a body, in bits, but for those that belong to a column. */
  enum Part {
    HEADER, SHAPE_NUMBERS, SHAPE_CODES, GAPS, LINK_DESCRIPTORS, LINK_OUTLIERS, REVISION_DESCRIPTORS, LISTED, TEXT_WIDTH, PARENT_WORDS, RIGHT_WORDS, LEFT_WORDS, PREVIOUS_REVISION_WORDS, LAST_REVISION_WORDS, TEXT_STARTS, PADDING
  }

  final long[] parts = new long[Part.values().length];

  // Per column, in bits.
  final long[] descriptorBits = new long[RowRecords.SLOTS];
  /** Equal descriptors have equal hashes. */
  final long[] descriptorHash = new long[RowRecords.SLOTS];
  final long[] wordBits = new long[RowRecords.SLOTS];
  final long[] offsetBits = new long[RowRecords.SLOTS];
  final long[] textBits = new long[RowRecords.SLOTS];

  RowPageDecoder decoder = RowPageDecoder.current();
  RowPageDirectory directory = decoder.directory;
  RowColumns columns = directory.columns;
  int bodyBytes;
  /** The first value of a column; one more entry behind the last. */
  final int[] firstValue = new int[RowRecords.SLOTS + 1];
  /** The record of each value, column by column in the order of the page. */
  final int[] recordOfValue = new int[RowRecords.SLOTS];
  final int[] rowOfValue = new int[RowRecords.SLOTS];

  private byte[] body = new byte[0];
  private int at;
  private int listedRecords;

  /** Decode a body and find its parts. */
  void open(final byte[] bytes, final int length, final long pageKey, final ShapeTable table) {
    decoder = RowPageDecoder.current();
    decoder.decode(bytes, length, pageKey, table);
    directory = decoder.directory;
    columns = directory.columns;
    body = bytes;
    bodyBytes = length;
    Arrays.fill(parts, 0);
    Arrays.fill(descriptorBits, 0, columns.columns, 0);
    Arrays.fill(wordBits, 0, columns.columns, 0);
    Arrays.fill(offsetBits, 0, columns.columns, 0);
    Arrays.fill(textBits, 0, columns.columns, 0);
    findValues();
    findParts();
  }

  private void findValues() {
    firstValue[0] = 0;
    for (int column = 0; column < columns.columns; column++) {
      firstValue[column + 1] = firstValue[column] + columns.valuesOfColumn[column];
    }
    int record = 0;
    for (int row = 0; row < directory.rows; row++) {
      final int shape = directory.shapeOfRow[row];
      int place = columns.firstPlace[shape];
      for (int i = 0; i < directory.recordsOfShape[shape]; i++, record++) {
        if (decoder.records.valueClass[record] == ValueClass.NONE) {
          continue;
        }
        final int column = columns.columnOfPlace[place];
        if (column != RowColumns.NO_COLUMN) {
          final int value = firstValue[column] + columns.firstValueOfPlace[place] + directory.rankOfRow[row];
          recordOfValue[value] = record;
          rowOfValue[value] = row;
        }
        place++;
      }
    }
    listedRecords = record;
  }

  int records() {
    return listedRecords;
  }

  private int u(final int bytes) {
    int value = 0;
    for (int i = 0; i < bytes; i++) {
      value |= (body[at++] & 0xFF) << (i << 3);
    }
    return value;
  }

  private void add(final Part part, final long bits) {
    parts[part.ordinal()] += bits;
  }

  private void lane(final Part part, final int count, final int width) {
    final long bytes = laneBytes(count, width);
    at += (int) bytes;
    add(part, (long) count * width);
    add(Part.PADDING, (bytes << 3) - (long) count * width);
  }

  private void findParts() {
    at = 0;
    final int flags = body[0] & 0xFF;
    final int rows = directory.rows;
    final int shapes = directory.shapes;
    at = RowPageLayout.HEADER_BYTES;
    add(Part.HEADER, at << 3);
    at += shapes * RowPageLayout.SHAPE_NUMBER_BYTES;
    add(Part.SHAPE_NUMBERS, (long) shapes * RowPageLayout.SHAPE_NUMBER_BYTES << 3);
    lane(Part.SHAPE_CODES, rows, bits(shapes - 1L));
    if ((flags & RowPageLayout.FLAG_GAP_LANE) != 0) {
      lane(Part.GAPS, rows, RowPageLayout.GAP_LANE_BITS);
    } else if ((flags & RowPageLayout.FLAG_GAP_LIST) != 0) {
      add(Part.GAPS, Short.SIZE);
      lane(Part.GAPS, u(Short.BYTES), RowPageLayout.GAP_LIST_BITS);
    }
    final int[] laneWidth = new int[RowPageLayout.LANES];
    for (int lane = 0; lane < RowPageLayout.LANES; lane++) {
      final int from = at;
      final int descriptor = u(Short.BYTES);
      laneWidth[lane] = descriptor & RowPageLayout.WIDTH_MASK;
      if (lane >= RowPageLayout.LINK_LANES) {
        final int size = 1 << (descriptor >>> RowPageLayout.REVISION_SIZE_SHIFT & 3);
        final int revisions = (descriptor & RowPageLayout.REVISION_DICTIONARY) != 0
            ? u(1)
            : 1;
        at += revisions * size;
        add(Part.REVISION_DESCRIPTORS, (long) (at - from) << 3);
        continue;
      }
      if (descriptor != RowPageLayout.LINK_NULL) {
        at += 1 << (descriptor >>> RowPageLayout.LINK_BASE_SHIFT & 3);
      }
      add(Part.LINK_DESCRIPTORS, (long) (at - from) << 3);
      if ((descriptor & RowPageLayout.LINK_OUTLIERS) != 0) {
        final int start = at;
        final int count = u(Short.BYTES);
        at += count * (Short.BYTES + (1 << (descriptor >>> RowPageLayout.LINK_OUTLIER_SHIFT & 3)));
        add(Part.LINK_OUTLIERS, (long) (at - start) << 3);
      }
    }
    if ((flags & RowPageLayout.FLAG_LISTED) != 0) {
      final int from = at;
      final int head = u(Short.BYTES);
      at += (head & RowPageLayout.LISTED_COUNT_MASK) * (Short.BYTES + (1 << (head >>> RowPageLayout.LISTED_SIZE_SHIFT)));
      add(Part.LISTED, (long) (at - from) << 3);
    }
    int startWidth = 0;
    if ((flags & RowPageLayout.FLAG_OWN_TEXTS) != 0) {
      startWidth = u(1);
      add(Part.TEXT_WIDTH, Byte.SIZE);
    }
    final int[] offsetWidth = new int[columns.columns];
    final int[] different = new int[columns.columns];
    for (int column = 0; column < columns.columns; column++) {
      final int from = at;
      final int descriptor = u(Short.BYTES);
      if (!ValueClass.isBytes(columns.classOfColumn[column])) {
        at += (1 << (descriptor & RowPageLayout.NUMBER_SIZE_MASK)) + ((descriptor & RowPageLayout.NUMBER_DIVISOR) != 0
            ? Integer.BYTES
            : 0);
      } else if (!directory.ownTexts[column]) {
        offsetWidth[column] = u(1);
        different[column] = u(Short.BYTES);
      }
      descriptorBits[column] = (long) (at - from) << 3;
      descriptorHash[column] = 0;
      for (int i = from; i < at; i++) {
        descriptorHash[column] = (descriptorHash[column] ^ body[i]) * 0xFF51_AFD7_ED55_8CCDL;
      }
    }
    final Part[] words = {Part.PARENT_WORDS, Part.RIGHT_WORDS, Part.LEFT_WORDS, Part.PREVIOUS_REVISION_WORDS, Part.LAST_REVISION_WORDS};
    for (int from = 0; from < RowPageLayout.LANES;) {
      int width = 0;
      int to = from;
      do {
        add(words[to], (long) rows * laneWidth[to]);
        width += laneWidth[to++];
      } while (to < RowPageLayout.LANES && width + laneWidth[to] <= RowPageLayout.GROUP_BITS);
      padded(rows, width);
      from = to;
    }
    valueWords(startWidth);
    for (int column = 0; column < columns.columns; column++) {
      if (!ValueClass.isBytes(columns.classOfColumn[column]) || directory.ownTexts[column]) {
        continue;
      }
      final int lane = at;
      padded(different[column] + 1, offsetWidth[column]);
      offsetBits[column] = (long) (different[column] + 1) * offsetWidth[column];
      long last = 0;
      final long bit = ((long) lane << 3) + (long) different[column] * offsetWidth[column];
      for (int i = 0; i < offsetWidth[column]; i++) {
        last |= (long) (body[(int) (bit + i >>> 3)] >>> (bit + i & 7) & 1) << i;
      }
      at += (int) last;
      textBits[column] = last << 3;
    }
    for (int column = 0; column < columns.columns; column++) {
      if (directory.ownTexts[column]) {
        for (int value = firstValue[column]; value < firstValue[column + 1]; value++) {
          textBits[column] += (long) decoder.records.textLength[recordOfValue[value]] << 3;
          at += decoder.records.textLength[recordOfValue[value]];
        }
      }
    }
    long sum = 0;
    for (final long part : parts) {
      sum += part;
    }
    for (int column = 0; column < columns.columns; column++) {
      sum += descriptorBits[column] + wordBits[column] + offsetBits[column] + textBits[column];
    }
    if (at != bodyBytes || sum != (long) bodyBytes << 3) {
      throw new IllegalStateException("parts end at " + at + " and have " + sum + " bits, the body has " + bodyBytes + " bytes");
    }
  }

  private void padded(final int count, final int width) {
    final long bytes = laneBytes(count, width);
    at += (int) bytes;
    add(Part.PADDING, (bytes << 3) - (long) count * width);
  }

  private void valueWords(final int startWidth) {
    final int[] rowsOfShape = new int[directory.shapes];
    for (int row = 0; row < directory.rows; row++) {
      rowsOfShape[directory.shapeOfRow[row]]++;
    }
    for (int shape = 0; shape < directory.shapes; shape++) {
      final int rows = rowsOfShape[shape];
      final int last = columns.firstPlace[shape + 1];
      for (int from = columns.firstPlace[shape]; from < last;) {
        int width = 0;
        int fields = 0;
        boolean withStart = false;
        int to = from;
        for (; to < last; to++) {
          final int column = columns.columnOfPlace[to];
          if (column == RowColumns.NO_COLUMN) {
            continue;
          }
          final boolean start = directory.ownTexts[column] && !withStart;
          final int needed = directory.widthOfColumn[column] + (start
              ? startWidth
              : 0);
          if (fields > 0 && width + needed > RowPageLayout.GROUP_BITS) {
            break;
          }
          if (start) {
            add(Part.TEXT_STARTS, (long) rows * startWidth);
          }
          wordBits[column] += (long) rows * directory.widthOfColumn[column];
          withStart |= start;
          width += needed;
          fields++;
        }
        padded(rows, width);
        from = to;
      }
    }
  }

  /**
   * Encode the page with other texts, which the encoder takes as bytes without a meaning.
   *
   * @param texts has the texts of all records
   * @param textAt where the text of each record is
   * @param dropped columns whose values the body does not hold, as if they were in overflow pages
   * @return the encoder, whose body names the shapes of this page
   */
  RowBodyEncoder encodeWith(final byte[] texts, final long[] textAt, final int[] textLength,
      final boolean @Nullable [] dropped) {
    final RowRecords from = decoder.records;
    final RowPageEncoder page = RowPageEncoder.current();
    final RowRecords to = page.records;
    final int count = from.count;
    to.firstKey = from.firstKey;
    to.count = count;
    System.arraycopy(from.slot, 0, to.slot, 0, count);
    System.arraycopy(from.kind, 0, to.kind, 0, count);
    System.arraycopy(from.valueClass, 0, to.valueClass, 0, count);
    System.arraycopy(from.name, 0, to.name, 0, count);
    System.arraycopy(from.path, 0, to.path, 0, count);
    for (int link = 0; link < RowRecords.LINKS; link++) {
      System.arraycopy(from.link[link], 0, to.link[link], 0, count);
    }
    System.arraycopy(from.children, 0, to.children, 0, count);
    System.arraycopy(from.descendants, 0, to.descendants, 0, count);
    System.arraycopy(from.previousRevision, 0, to.previousRevision, 0, count);
    System.arraycopy(from.lastRevision, 0, to.lastRevision, 0, count);
    System.arraycopy(from.number, 0, to.number, 0, count);
    System.arraycopy(textAt, 0, to.textAt, 0, count);
    System.arraycopy(textLength, 0, to.textLength, 0, count);
    to.texts = MemorySegment.ofArray(texts);
    for (int column = 0; column < columns.columns; column++) {
      if (dropped != null && dropped[column]) {
        for (int value = firstValue[column]; value < firstValue[column + 1]; value++) {
          to.valueClass[recordOfValue[value]] = ValueClass.isBytes(columns.classOfColumn[column]) && columns.classOfColumn[column] == ValueClass.TEXT
              || columns.classOfColumn[column] >= ValueClass.DATE && columns.classOfColumn[column] <= ValueClass.TIME_Z || columns.classOfColumn[column] == ValueClass.TIME_MILLIS
              ? ValueClass.OVERFLOW_TEXT
              : ValueClass.OVERFLOW_NUMBER;
        }
      }
    }
    page.encoder.encode(to, Long.MAX_VALUE, 0);
    final ShapeBatch shapes = page.encoder.rows.shapes;
    for (int shape = 0; shape < shapes.size; shape++) {
      shapes.numbers[shape] = directory.shapeNumber[Math.min(shape, directory.shapes - 1)];
    }
    page.encoder.setShapeNumbers();
    return page.encoder;
  }
}
