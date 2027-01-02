/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

import static io.sirix.page.row.RowPageLayout.GAP_LANE_BITS;
import static io.sirix.page.row.RowPageLayout.GAP_LIST_BITS;
import static io.sirix.page.row.RowPageLayout.GROUP_BITS;
import static io.sirix.page.row.RowPageLayout.LANES;
import static io.sirix.page.row.RowPageLayout.LINK_LANES;
import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowPageLayout.laneBytes;

/**
 * Writes the body of a row page (FMT-262). The numbers of the shapes stay open until the page is known
 * to take the row form: {@link #setShapeNumbers} puts them in.
 */
final class RowBodyEncoder {

  /** A group without a text of its own so far. */
  private static final int NO_START = -1;

  /**
   * No body has more bytes beside its texts, whatever its records are. There are at most 1,024 rows,
   * shapes, columns and values, and a lane ends with a part of a byte.
   */
  private static final int MOST_BESIDE_TEXTS = RowPageLayout.HEADER_BYTES
      + RowPageLayout.MAX_ROWS * RowPageLayout.SHAPE_NUMBER_BYTES
      // Shape codes and gaps: at most 10 bits a row, or 20 bits for at most half of them.
      + 2 * (2 + RowPageLayout.MAX_ROWS * 2)
      // Three link lanes: a descriptor, a base, and for each row an outlier.
      + 3 * (2 + Long.BYTES + 2 + RowPageLayout.MAX_ROWS * (2 + Long.BYTES))
      + 2 * (3 + RowPageLayout.MAX_REVISIONS_IN_DICTIONARY * Long.BYTES)
      + 2 + RowPageLayout.MAX_LISTED * (2 + Long.BYTES)
      + RowRecords.SLOTS * Long.BYTES // hashes
      // The width of a text start and the columns: a descriptor, a base and a divisor.
      + 1 + RowRecords.SLOTS * (2 + Long.BYTES + Integer.BYTES)
      // Row words, and value words of at least one value each.
      + LANES * (RowPageLayout.MAX_ROWS * Long.BYTES + 1) + RowRecords.SLOTS * (Long.BYTES + 1)
      // Dictionaries: an offset of at most four bytes for each text and one more for each column.
      + RowRecords.SLOTS * 2 * Integer.BYTES + RowRecords.SLOTS;

  final RowSplitter rows = new RowSplitter();
  final RowBytes out = new RowBytes(MOST_BESIDE_TEXTS + Long.BYTES);
  private final RowLaneEncoder lanes = new RowLaneEncoder();
  private final RowColumnEncoder values = new RowColumnEncoder();

  /** Values of one kind for each row. */
  private final long[] perRow = new long[RowPageLayout.MAX_ROWS];

  /**
   * Encode the records, of which there is at least one.
   *
   * @param valueBytes the columns of the values with their descriptors, dictionaries and texts have at least so many
   * @return {@code false} if the page has labels that no row page has, or if the body has more than {@code mostBytes}; there is none then
   */
  boolean encode(final RowRecords records, final long mostBytes, final long valueBytes) {
    rows.split(records);
    values.collect(records, rows);
    out.size = 0;
    final boolean labelled = records.anyLabel != 0;
    if (labelled && rows.labels.isRefused()) {
      return false;
    }
    out.reserve(MOST_BESIDE_TEXTS + values.bytesOfTexts + (labelled
        ? rows.labels.mostBytes(rows.rows, records.beside)
        : 0));
    final int shapes = rows.shapes.size;
    out.size = RowPageLayout.HEADER_BYTES + shapes * RowPageLayout.SHAPE_NUMBER_BYTES;
    for (int row = 0; row < rows.rows; row++) {
      perRow[row] = rows.shapeOfRow[row];
    }
    out.appendLane(perRow, 0, rows.rows, bits(shapes - 1L));
    int flags = writeGaps(records);
    for (int lane = 0; lane < LANES; lane++) {
      if (lane < LINK_LANES) {
        lanes.encodeLink(lane, records, rows, out);
      } else {
        lanes.encodeRevision(lane, records, rows, out);
      }
    }
    if (rows.listed > 0) {
      flags |= RowPageLayout.FLAG_LISTED;
      writeListed();
    }
    if (labelled) {
      flags |= RowPageLayout.FLAG_LABELS;
      rows.labels.write(records, rows, out);
    }
    if (records.anyHash != 0) {
      flags |= RowPageLayout.FLAG_HASHES;
      writeHashes(records);
    }
    final long rowWords = leastBytesOfRowWords();
    // A page near the limit is often told by this, before its texts are compared with each other.
    if (out.size + rowWords + valueBytes > mostBytes) {
      return false;
    }
    values.placeTexts(rows, records.texts, out);
    if (values.startBits > 0) {
      flags |= RowPageLayout.FLAG_OWN_TEXTS;
    }
    values.describe(out);
    if (out.size + rowWords + values.leastBytesOfValues() > mostBytes) {
      return false;
    }
    writeRowWords();
    for (int shape = 0; shape < shapes; shape++) {
      writeValueWords(shape);
    }
    values.writeTexts(rows, records.texts, out);
    out.set(0, flags | (rows.rows - 1L) << RowPageLayout.ROWS_SHIFT | (shapes - 1L) << RowPageLayout.SHAPES_SHIFT
        | (long) records.slot[0] << RowPageLayout.FIRST_SLOT_SHIFT, Long.BYTES);
    return true;
  }

  /** Put the numbers of the shapes into the body. */
  void setShapeNumbers() {
    final ShapeBatch shapes = rows.shapes;
    for (int shape = 0; shape < shapes.size; shape++) {
      out.set(RowPageLayout.HEADER_BYTES + shape * RowPageLayout.SHAPE_NUMBER_BYTES, shapes.numbers[shape],
          RowPageLayout.SHAPE_NUMBER_BYTES);
    }
  }

  private int writeGaps(final RowRecords records) {
    int gaps = 0;
    for (int row = 1; row < rows.rows; row++) {
      final int first = rows.firstRecord[row];
      if (records.slot[first] != records.slot[first - 1] + 1) {
        perRow[gaps++] = row | (long) records.slot[first] << GAP_LANE_BITS;
      }
    }
    if (gaps == 0) {
      return 0;
    }
    if (2 + laneBytes(gaps, GAP_LIST_BITS) < laneBytes(rows.rows, GAP_LANE_BITS)) {
      out.append(gaps, 2);
      out.appendLane(perRow, 0, gaps, GAP_LIST_BITS);
      return RowPageLayout.FLAG_GAP_LIST;
    }
    for (int row = 0; row < rows.rows; row++) {
      perRow[row] = records.slot[rows.firstRecord[row]];
    }
    out.appendLane(perRow, 0, rows.rows, GAP_LANE_BITS);
    return RowPageLayout.FLAG_GAP_LANE;
  }

  private void writeListed() {
    int size = 0;
    for (int i = 0; i < rows.listed; i++) {
      size = Math.max(size, RowPageLayout.sizeCode(rows.listedValues[i]));
    }
    out.append(rows.listed | size << RowPageLayout.LISTED_SIZE_SHIFT, 2);
    for (int i = 0; i < rows.listed; i++) {
      out.append(rows.listedKeys[i], 2);
    }
    for (int i = 0; i < rows.listed; i++) {
      out.append(rows.listedValues[i], 1 << size);
    }
  }

  /** The hashes of all rows of a shape stand together. */
  private void writeHashes(final RowRecords records) {
    final ShapeBatch shapes = rows.shapes;
    final long[] firstOfShape = perRow; // there are not more shapes than rows
    long next = out.size;
    for (int shape = 0; shape < shapes.size; shape++) {
      firstOfShape[shape] = next;
      next += (long) rows.rowsOfShape[shape] * hashesOfRow(shapes, shape) * Long.BYTES;
    }
    out.size = (int) next;
    for (int row = 0; row < rows.rows; row++) {
      final int shape = rows.shapeOfRow[row];
      for (int recordIndex = rows.firstRecord[row]; recordIndex < rows.firstRecord[row + 1]; recordIndex++) {
        if (RowRecordKinds.has(records.kind[recordIndex], RowRecordKinds.HASH)) {
          // The rows with a shape come in their order, so the next hash goes behind the last one.
          out.set((int) firstOfShape[shape], records.hash[recordIndex], Long.BYTES);
          firstOfShape[shape] += Long.BYTES;
        }
      }
    }
  }

  private static int hashesOfRow(final ShapeBatch shapes, final int shape) {
    return ShapeEntry.hashesUpTo(shapes.entries, (shapes.firstRecord[shape] + shapes.records(shape) - 1) * ShapeEntry.LONGS);
  }

  private long leastBytesOfRowWords() {
    long width = 0;
    for (final int laneWidth : lanes.widths) {
      width += laneWidth;
    }
    return width * rows.rows + 7 >>> 3;
  }

  private void writeRowWords() {
    int from = 0;
    while (from < LANES) {
      int to = from;
      int width = 0;
      do {
        width += lanes.widths[to++];
      } while (to < LANES && width + lanes.widths[to] <= GROUP_BITS);
      Arrays.fill(perRow, 0, rows.rows, 0);
      for (int lane = from, shift = 0; lane < to; shift += lanes.widths[lane++]) {
        or(lanes.codes[lane], 0, shift, rows.rows);
      }
      out.appendLane(perRow, 0, rows.rows, width);
      from = to;
    }
  }

  /** Put the codes of a field into the words of the rows. */
  private void or(final long[] codes, final int first, final int shift, final int count) {
    for (int row = 0; row < count; row++) {
      perRow[row] |= codes[first + row] << shift;
    }
  }

  // Sonar S135: the exits of this hot loop are its compiled shape. Funnelling them through one exit
  // adds a flag test to every step.
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings({"java:S135", "java:S3776"})
  private void writeValueWords(final int shape) {
    final RowColumns columns = values.columns;
    final int count = rows.rowsOfShape[shape];
    final int end = columns.firstPlace[shape + 1];
    int from = columns.firstPlace[shape];
    while (from < end) {
      if (columns.columnOfPlace[from] == RowColumns.NO_COLUMN) {
        from++;
        continue;
      }
      Arrays.fill(perRow, 0, count, 0);
      int width = 0;
      int fields = 0;
      int start = NO_START;
      int place = from;
      for (; place < end; place++) {
        final int column = columns.columnOfPlace[place];
        if (column == RowColumns.NO_COLUMN) {
          continue;
        }
        final boolean own = values.ownTexts[column];
        final int needed = values.widthOfColumn[column] + (own && start < 0
            ? values.startBits
            : 0);
        if (fields > 0 && width + needed > GROUP_BITS) {
          break;
        }
        final int first = columns.firstValueOfPlace[place];
        if (own) {
          if (start < 0) {
            start = first;
            or(values.ownStart, start, width, count);
            width += values.startBits;
          }
          for (int row = 0; row < count; row++) {
            perRow[row] |= (values.codes[first + row] - values.ownStart[start + row]) << width;
          }
        } else {
          or(values.codes, first, width, count);
        }
        width += values.widthOfColumn[column];
        fields++;
      }
      out.appendLane(perRow, 0, count, width);
      from = place;
    }
  }
}
