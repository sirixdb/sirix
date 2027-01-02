/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.SirixDeweyID;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

/**
 * Encodes pages of the slotted form as the body of a row page (FMT-261 to FMT-265). A page is encoded
 * first; its new shapes get their numbers only when the writer has chosen the row form, so that a page
 * that stays in the slotted form adds none. It keeps its memory between pages and belongs to one
 * thread.
 */
public final class RowPageEncoder {

  /** The page has more bytes than the caller asked for. */
  public static final String TOO_LARGE = "the row form is too large";

  private static final String NO_LABELS_OF_ROWS = "the page has labels that no row page has";

  /** Nearly every row of the page has a shape of its own, which nobody has seen before. */
  public static final String NO_SHAPE_SHARED = "the rows of the page share no shape";

  /** The rows that end within so many records are looked at first: none of them may have a known shape. */
  private static final int FIRST_PROBED_RECORDS = 64;
  /** If one has, or there are too few, the rows that end within so many are looked at. */
  private static final int PROBED_RECORDS = 256;
  /** Fewer rows say nothing. */
  private static final int LEAST_PROBED_ROWS = 8;
  /** One row of so many has to have a known shape. */
  private static final int ROWS_FOR_A_KNOWN_SHAPE = 8;

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<RowPageEncoder> SCRATCH = ThreadLocal.withInitial(RowPageEncoder::new);

  final RowRecords records = new RowRecords();
  final RowBodyEncoder encoder = new RowBodyEncoder();
  private final RowBytes scratch = new RowBytes(4 * RowRecords.MAX_FIXED_BYTES);
  private final int[] starts = new int[RowRecords.SLOTS + 1];
  private final LabelsBesideRows labelsBeside = new LabelsBesideRows();
  private final RowBytes image = new RowBytes(4 * RowRecords.MAX_FIXED_BYTES);
  /** Whether the body names every shape by its number. */
  private boolean finished;

  private RowPageEncoder() {}

  /** The encoder of this thread. */
  public static RowPageEncoder current() {
    return SCRATCH.get();
  }

  /**
   * Encode a page.
   *
   * @param page a page in the slotted form, with every record in its heap
   * @return {@code null}, or why the page cannot have the row form
   */
  public @Nullable String encode(final MemorySegment page, final long pageKey) {
    return encode(page, pageKey, null, RowPageOpener.MAX_BODY_BYTES, 0);
  }

  /**
   * Encode a page if it has a chance to be small enough.
   *
   * @param page a page in the slotted form, with every record in its heap
   * @param symbols the symbol table of its compressed texts, {@code null} if it has none
   * @param mostBytes the encoder may give up as soon as it knows that the body has more bytes
   * @param valueBytes so many bytes of the body the values are known to need, {@link RowSizeBound#valueBytes}; 0 if
   *        nothing is known
   * @return {@code null}, or why the page cannot have the row form or {@link #TOO_LARGE}
   */
  public @Nullable String encode(final MemorySegment page, final long pageKey, final byte @Nullable [][] symbols,
      final long mostBytes, final long valueBytes) {
    return encode(page, pageKey, symbols, mostBytes, valueBytes, null, null);
  }

  /** An empty place for the labels that the caller gives {@link #encode}. It is this encoder's own. */
  public LabelsBesideRows labelsBeside() {
    labelsBeside.clear();
    return labelsBeside;
  }

  /**
   * As {@link #encode(MemorySegment, long, byte[][], long, long)}, for a page whose shapes would have to be paid.
   *
   * @param shapes looks at the first rows; {@code null} if the page is encoded whatever shapes it has
   * @param beside the labels of the records of the page that are not in its heap, {@code null} if there are none
   * @return also {@link #NO_SHAPE_SHARED}
   */
  public @Nullable String encode(final MemorySegment page, final long pageKey, final byte @Nullable [][] symbols,
      final long mostBytes, final long valueBytes, final @Nullable ShapeAppender shapes,
      final @Nullable LabelsBesideRows beside) {
    finished = false;
    final String reason = read(page, pageKey, symbols, shapes);
    if (reason != null) {
      return reason;
    }
    if (records.count == 0) {
      return "the page has no record";
    }
    if (beside != null) {
      if (records.anyLabel == 0 || !beside.isEncodable()) {
        return NO_LABELS_OF_ROWS;
      }
      records.beside = beside;
    }
    final boolean limited = mostBytes < RowPageOpener.MAX_BODY_BYTES;
    if (encoder.encode(records, limited
        ? mostBytes
        : RowPageOpener.MAX_BODY_BYTES, valueBytes) && bodyBytes() <= RowPageOpener.MAX_BODY_BYTES) {
      return null;
    }
    if (records.anyLabel != 0 && encoder.rows.labels.isRefused()) {
      return NO_LABELS_OF_ROWS;
    }
    return limited
        ? TOO_LARGE
        : "the row form is larger than a page may be";
  }

  private @Nullable String read(final MemorySegment page, final long pageKey, final byte @Nullable [][] symbols,
      final @Nullable ShapeAppender shapes) {
    records.labelStep = SirixDeweyID.getDistanceToSibling();
    records.start(page, pageKey, symbols);
    try {
      if (shapes != null) {
        // No more than one row ends with each record, so one of so many is any at all.
        String reason = look(shapes, FIRST_PROBED_RECORDS, FIRST_PROBED_RECORDS);
        if (reason == null) {
          reason = look(shapes, PROBED_RECORDS, ROWS_FOR_A_KNOWN_SHAPE);
        }
        if (reason != null) {
          return reason;
        }
      }
      return records.readUpTo(RowRecords.SLOTS)
          ? null
          : RowRecords.NOT_EXACT;
    } finally {
      records.finish();
    }
  }

  /** Read so many records, and say why the page has no row form if their rows show it. */
  private @Nullable String look(final ShapeAppender shapes, final int upTo, final int rowsForAKnownShape) {
    if (!records.readUpTo(upTo)) {
      return RowRecords.NOT_EXACT;
    }
    return shareShapes(shapes, rowsForAKnownShape)
        ? null
        : NO_SHAPE_SHARED;
  }

  /** Whether enough of the rows that were read so far have a shape that is known, or there are too few of them. */
  private boolean shareShapes(final ShapeAppender shapes, final int rowsForAKnownShape) {
    final RowSplitter rows = encoder.rows;
    final int ended = rows.startProbe(records);
    if (ended < LEAST_PROBED_ROWS) {
      return true;
    }
    int known = 0;
    for (int row = 0; row < ended; row++) {
      if (rows.hasShapeInFront(records, row) || shapes.isKnown(rows.shapes, rows.shapes.size - 1)) {
        known++;
        if (known * rowsForAKnownShape >= ended) {
          return true;
        }
      }
    }
    shapes.remember(rows.shapes);
    return false;
  }

  /**
   * Encode the records of a decoded page once more, with the numbers that its shapes have.
   *
   * @return {@code null} if there is a body to compare with that of the page, or what the writer does in another way
   */
  public @Nullable String encodeAgain(final RowPageDecoder decoder) {
    finished = false;
    final RowRecords decoded = decoder.records;
    scratch.size = 0;
    for (int recordIndex = 0; recordIndex < decoded.count; recordIndex++) {
      starts[recordIndex] = scratch.size;
      image.reserve(decoded.maxBytes(recordIndex));
      final int length = decoded.write(recordIndex, image.bytes);
      scratch.reserve(length);
      System.arraycopy(image.bytes, 0, scratch.bytes, scratch.size, length);
      scratch.size += length;
    }
    starts[decoded.count] = scratch.size;
    // From the images and not from the decoded values: a text that has to be a number is found so.
    if (!records.parse(decoded, MemorySegment.ofArray(scratch.bytes), starts)) {
      // A decoder that has read the page completely has refused such a record.
      throw new IllegalStateException("A decoded record of the page is not in the form that the writer gives");
    }
    encoder.encode(records, Long.MAX_VALUE, 0);
    final ShapeBatch shapes = encoder.rows.shapes;
    final RowPageDirectory directory = decoder.directory;
    if (shapes.size != directory.shapes) {
      return "its rows are divided in another way than the writer does";
    }
    for (int shape = 0; shape < shapes.size; shape++) {
      final int first = directory.firstLongOfShape[shape];
      final int size = ShapeExtension.sizeOf(directory.entries, first, directory.recordsOfShape[shape]);
      if (!Arrays.equals(shapes.entries, shapes.firstRecord[shape] * ShapeEntry.LONGS,
          shapes.firstRecord[shape + 1] * ShapeEntry.LONGS, directory.entries, first,
          first + ShapeExtension.units(size) * ShapeEntry.LONGS)) {
        return "its rows have other shapes than the writer gives them";
      }
      shapes.numbers[shape] = directory.shapeNumber[shape];
    }
    encoder.setShapeNumbers();
    finished = true;
    return null;
  }

  /** The bytes of the body. */
  public int bodyBytes() {
    return encoder.out.size;
  }

  /**
   * Whether the page pays for the shapes that the table does not have (FMT-265).
   *
   * @param saved the bytes that the page may spend on them
   */
  public boolean paysForShapes(final ShapeAppender shapes, final long saved) {
    return shapes.isWorth(encoder.rows.shapes, saved, scratch);
  }

  /**
   * What {@link #paysForShapes} is going to say if this says yes for at most as many bytes. It leaves nothing
   * on an account.
   */
  public boolean wouldPayForShapes(final ShapeAppender shapes, final long saved) {
    return saved >= 0 && shapes.missing(encoder.rows.shapes, scratch) <= saved;
  }

  /**
   * Add the new shapes of the page to the shape table and put the numbers of all into the body.
   *
   * @return {@code false} if the shape table has no room; it is unchanged then
   */
  public boolean addShapes(final ShapeAppender shapes) {
    finished = shapes.addNew(encoder.rows.shapes);
    if (finished) {
      encoder.setShapeNumbers();
    }
    return finished;
  }

  /**
   * The body, in the first {@link #bodyBytes} bytes. It is valid until the next page is encoded.
   *
   * @throws IllegalStateException if {@link #addShapes} did not succeed for this page
   */
  public byte[] body() {
    if (!finished) {
      throw new IllegalStateException("The shapes of the page have no numbers");
    }
    return encoder.out.bytes;
  }

  /** The number of records, removed markers included. */
  public int records() {
    return records.count;
  }

  /** The slot of a record; the slots ascend. */
  public int slot(final int recordIndex) {
    return records.slot[recordIndex];
  }

  /** Whether the value of a record is in its overflow page. */
  public boolean hasOverflowValue(final int recordIndex) {
    return ValueClass.isOverflow(records.valueClass[recordIndex]);
  }
}
