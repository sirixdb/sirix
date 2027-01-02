/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.NodeKind;

import java.lang.foreign.MemorySegment;
import java.util.function.Consumer;

/**
 * Names the forms that the body of a row page has, for the inventory of the frozen corpus (FMT-405). The
 * descriptors are read here from the bytes, in the order of FMT-262; only the columns and their classes, which
 * are in no byte of the page, come from the directory that a reader makes.
 */
public final class RowPageForms {

  /** The constants of {@link ValueClass} that a shape can hold, by value. */
  private static final String[] VALUE_CLASSES = {null, "INTEGER", "BOOLEAN", "TEXT", "DATE", "TIME_T", "TIME_SPACE",
      "TIME_Z", "LONG", "NUMBER_BYTES", "OVERFLOW_TEXT", "DOUBLE", "TIME_MILLIS", "OVERFLOW_NUMBER"};

  private final byte[] body;
  private final Consumer<String> forms;
  private int at;

  private RowPageForms(final byte[] body, final Consumer<String> forms) {
    this.body = body;
    this.forms = forms;
  }

  /**
   * @param body the body of a row page that a reader accepts, at its first byte
   * @param length the bytes of the body
   * @param pageKey the page key
   * @param table a shape table with the shapes of the page
   * @param forms takes the names
   */
  public static void read(final byte[] body, final int length, final long pageKey, final ShapeTable table,
      final Consumer<String> forms) {
    final RowPageDirectory directory = new RowPageDirectory();
    directory.open(MemorySegment.ofArray(body), 0, length, pageKey, table);
    final RowPageForms reader = new RowPageForms(body, forms);
    reader.records(directory);
    reader.descriptors(directory);
  }

  /** Whether a page keeps no list of where its shapes stand in its bodies, because they have the numbers of its only one. */
  public static boolean hasShapesAsInBody(final RowPage page) {
    return page.hasShapesAsInBody();
  }

  private void records(final RowPageDirectory directory) {
    for (int shape = 0; shape < directory.shapes; shape++) {
      for (int recordIndex = 0; recordIndex < directory.recordsOfShape[shape]; recordIndex++) {
        final long head = directory.entries[directory.firstLongOfShape[shape] + recordIndex * ShapeEntry.LONGS];
        forms.accept("row-record:" + NodeKind.getKind((byte) ShapeEntry.kind(head)).name());
        final int valueClass = ShapeEntry.valueClass(head);
        if (valueClass != ValueClass.NONE) {
          forms.accept("ValueClass." + VALUE_CLASSES[valueClass]);
        }
      }
    }
  }

  private void descriptors(final RowPageDirectory directory) {
    final int flags = body[0] & 0xFF;
    at = RowPageLayout.HEADER_BYTES + directory.shapes * RowPageLayout.SHAPE_NUMBER_BYTES
        + (int) RowPageLayout.laneBytes(directory.rows, RowPageLayout.bits(directory.shapes - 1L));
    if ((flags & RowPageLayout.FLAG_GAP_LANE) != 0) {
      at += (int) RowPageLayout.laneBytes(directory.rows, RowPageLayout.GAP_LANE_BITS);
    } else if ((flags & RowPageLayout.FLAG_GAP_LIST) != 0) {
      final int gaps = unsignedShort();
      at += (int) RowPageLayout.laneBytes(gaps, RowPageLayout.GAP_LIST_BITS);
    }
    for (int lane = 0; lane < RowPageLayout.LINK_LANES; lane++) {
      link();
    }
    for (int lane = RowPageLayout.LINK_LANES; lane < RowPageLayout.LANES; lane++) {
      revision();
    }
    if ((flags & RowPageLayout.FLAG_LISTED) != 0) {
      final int listed = unsignedShort();
      at += (listed & RowPageLayout.LISTED_COUNT_MASK)
          * (Short.BYTES + (1 << (listed >>> RowPageLayout.LISTED_SIZE_SHIFT)));
    }
    if ((flags & RowPageLayout.FLAG_LABELS) != 0) {
      labels(directory.rows);
    }
    if ((flags & RowPageLayout.FLAG_HASHES) != 0) {
      at += hashes(directory) * Long.BYTES;
    }
    if ((flags & RowPageLayout.FLAG_OWN_TEXTS) != 0) {
      at++;
    }
    for (int column = 0; column < directory.columns.columns; column++) {
      if (ValueClass.isBytes(directory.columns.classOfColumn[column])) {
        text(directory.columns.classOfColumn[column] == ValueClass.NUMBER_BYTES);
      } else {
        number();
      }
    }
  }

  /** The section of the labels, up to those beside the rows. */
  private void labels(final int rows) {
    at += Integer.BYTES;
    final int prefixes = unsignedShort();
    final int offsetWidth = body[at++] & 0xFF;
    final int descriptor = unsignedShort();
    at += 1 << (descriptor & RowPageLayout.NUMBER_SIZE_MASK);
    if ((descriptor & RowPageLayout.NUMBER_DIVISOR) != 0) {
      at += Integer.BYTES;
    }
    final int width = RowPageLayout.bits(prefixes - 1L)
        + (descriptor >>> RowPageLayout.COLUMN_WIDTH_SHIFT & RowPageLayout.WIDTH_MASK);
    at += (int) RowPageLayout.laneBytes(rows, width);
    final int bytesOfPrefixes = bits(at, prefixes * offsetWidth, offsetWidth);
    at += (int) RowPageLayout.laneBytes(prefixes + 1, offsetWidth) + bytesOfPrefixes;
    final int beside = unsignedShort();
    for (int label = 0; label < beside; label++) {
      at += Short.BYTES;
      final int length = unsignedShort();
      at += length;
    }
    forms.accept(beside == 0
        ? "row-labels:of-rows"
        : "row-labels:beside-rows");
  }

  /** The number of stored hashes: one for each record of a row whose kind has one. */
  private static int hashes(final RowPageDirectory directory) {
    int hashes = 0;
    for (int row = 0; row < directory.rows; row++) {
      final int shape = directory.shapeOfRow[row];
      for (int recordIndex = 0; recordIndex < directory.recordsOfShape[shape]; recordIndex++) {
        final long head = directory.entries[directory.firstLongOfShape[shape] + recordIndex * ShapeEntry.LONGS];
        if (RowRecordFixture.WITH_HASH.contains(ShapeEntry.kind(head))) {
          hashes++;
        }
      }
    }
    return hashes;
  }

  /** Some bits from a place on, the lowest of each byte first. */
  private int bits(final int from, final int firstBit, final int width) {
    int value = 0;
    for (int bit = 0; bit < width; bit++) {
      final int place = firstBit + bit;
      value |= (body[from + (place >>> 3)] >>> (place & 7) & 1) << bit;
    }
    return value;
  }

  private void link() {
    final int descriptor = unsignedShort();
    if (descriptor == RowPageLayout.LINK_NULL) {
      forms.accept("row-link:none");
      return;
    }
    forms.accept((descriptor & RowPageLayout.LINK_RELATIVE) != 0
        ? "row-link:relative"
        : "row-link:absolute");
    at += 1 << (descriptor >>> RowPageLayout.LINK_BASE_SHIFT & 3);
    if ((descriptor & RowPageLayout.LINK_OUTLIERS) != 0) {
      forms.accept("row-link:outliers");
      final int outliers = unsignedShort();
      at += outliers * (Short.BYTES + (1 << (descriptor >>> RowPageLayout.LINK_OUTLIER_SHIFT & 3)));
    }
  }

  private void revision() {
    final int descriptor = unsignedShort();
    final int size = 1 << (descriptor >>> RowPageLayout.REVISION_SIZE_SHIFT & 3);
    if ((descriptor & RowPageLayout.REVISION_DICTIONARY) != 0) {
      forms.accept("row-revision:dictionary");
      final int revisions = body[at++] & 0xFF;
      at += revisions * size;
    } else {
      forms.accept("row-revision:base");
      at += size;
    }
  }

  private void number() {
    final int descriptor = unsignedShort();
    at += 1 << (descriptor & RowPageLayout.NUMBER_SIZE_MASK);
    if ((descriptor & RowPageLayout.NUMBER_DIVISOR) != 0) {
      forms.accept("row-number:divisor");
      at += Integer.BYTES;
    } else {
      forms.accept("row-number:base");
    }
  }

  private void text(final boolean decimals) {
    final int descriptor = unsignedShort();
    if ((descriptor & (RowPageLayout.TEXT_NUMBERS | RowPageLayout.TEXT_LETTERS)) != 0) {
      packed(descriptor, decimals);
      return;
    }
    if ((descriptor & RowPageLayout.TEXT_OWN) != 0) {
      forms.accept("row-text:own");
    } else {
      forms.accept("row-text:dictionary");
      at += 1 + Short.BYTES;
    }
  }

  /** A column of FMT-278; what a dictionary has in front of its lane stands behind all descriptors. */
  private void packed(final int descriptor, final boolean decimals) {
    final boolean dictionary = (descriptor & RowPageLayout.TEXT_PACKED_DICTIONARY) != 0;
    final boolean letters = (descriptor & RowPageLayout.TEXT_LETTERS) != 0;
    forms.accept((letters
        ? "row-text:letters"
        : decimals
            ? "row-text:decimals"
            : "row-text:numbers")
        + (dictionary
            ? "-in-dictionary"
            : ""));
    if (dictionary) {
      at += Short.BYTES;
    } else if (!letters) {
      at += (decimals
          ? 2
          : 0) + (1 << (descriptor >>> RowPageLayout.TEXT_BASE_SHIFT & RowPageLayout.NUMBER_SIZE_MASK));
      if ((descriptor & RowPageLayout.TEXT_DIVISOR) != 0) {
        forms.accept("row-text:divisor");
        at += Integer.BYTES;
      }
    }
  }

  private int unsignedShort() {
    final int value = body[at] & 0xFF | (body[at + 1] & 0xFF) << 8;
    at += Short.BYTES;
    return value;
  }
}
