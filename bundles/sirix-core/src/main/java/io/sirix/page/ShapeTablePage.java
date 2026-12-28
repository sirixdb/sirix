/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.VarInt;
import io.sirix.page.row.ShapeReader;
import io.sirix.page.row.ShapeTable;

import java.util.ArrayList;
import java.util.List;

/**
 * A page of the shape table of a resource (FMT-266): a segment of the table, and the references of the
 * pages with all older segments. The newest one is named by the revision root.
 */
public final class ShapeTablePage implements Page {

  /** The most older segments. */
  static final int MAX_OLDER_SEGMENTS = 1_024;
  /** The most bytes of the shapes of one page. */
  static final int MAX_SHAPE_BYTES = 1 << 26;
  /** A shape has at least its length and the kind of one record. */
  private static final int MIN_SHAPE_BYTES = 2;

  private final List<PageReference> older;
  private final int[] olderShapes;
  private final int[] olderBytes;
  private final int firstShape;
  private final int shapes;
  private final byte[] shapeBytes;

  /**
   * @param older the pages of the older segments, oldest first
   * @param olderShapes the shapes of each older segment
   * @param olderBytes the shape bytes of each older segment
   * @param shapes the shapes of this page
   * @param shapeBytes the shapes of this page, one behind the other; the page takes the array
   */
  public ShapeTablePage(final List<PageReference> older, final int[] olderShapes, final int[] olderBytes,
      final int shapes, final byte[] shapeBytes) {
    if (olderShapes.length != older.size() || olderBytes.length != older.size()) {
      throw new IllegalArgumentException(older.size() + " older segments with " + olderShapes.length
          + " numbers of shapes and " + olderBytes.length + " sizes");
    }
    requireAtMost("older segments", older.size(), 0, MAX_OLDER_SEGMENTS);
    long first = 0;
    for (int segment = 0; segment < olderShapes.length; segment++) {
      requireSegment(olderShapes[segment], olderBytes[segment]);
      first += olderShapes[segment];
    }
    requireSegment(shapes, shapeBytes.length);
    requireAtMost("shapes of all segments", first + shapes, 1, ShapeTable.MAX_SHAPES);
    this.older = older;
    this.olderShapes = olderShapes;
    this.olderBytes = olderBytes;
    this.firstShape = (int) first;
    this.shapes = shapes;
    this.shapeBytes = shapeBytes;
  }

  private static void requireSegment(final long shapes, final long bytes) {
    requireAtMost("shapes of a segment", shapes, 1, ShapeTable.MAX_SHAPES);
    requireAtMost("shape bytes of a segment", bytes, shapes * MIN_SHAPE_BYTES, MAX_SHAPE_BYTES);
  }

  private static void requireAtMost(final String what, final long value, final long least, final long most) {
    if (value < least || value > most) {
      throw new IllegalStateException(
          "Damaged shape-table page: " + value + " as the number of " + what + " (" + least + " to " + most + ")");
    }
  }

  /** The number of older segments. */
  public int olderSegments() {
    return olderShapes.length;
  }

  /** The page of an older segment. */
  public PageReference olderReference(final int segment) {
    return older.get(segment);
  }

  /** The shapes of an older segment. */
  public int olderShapes(final int segment) {
    return olderShapes[segment];
  }

  /** The shape bytes of an older segment. */
  public int olderBytes(final int segment) {
    return olderBytes[segment];
  }

  /** The number of the first shape of this page. */
  public int firstShape() {
    return firstShape;
  }

  /** The shapes of this page. */
  public int shapes() {
    return shapes;
  }

  /** The shapes of this page, one behind the other. The array is that of the page. */
  public byte[] shapeBytes() {
    return shapeBytes;
  }

  /** Read what follows the envelope. */
  static ShapeTablePage read(final BytesIn<?> source) {
    final int older = readCount(source, "older segments", MAX_OLDER_SEGMENTS);
    // Each older segment has at least one byte in the reference block and two sizes.
    requireAtMost("older segments", older, 0, source.remaining() / 3);
    final List<PageReference> references = new ArrayList<>(older);
    try {
      SerializationType.readReferenceBlock(source, older, references);
    } catch (final IndexOutOfBoundsException cut) {
      throw new IllegalStateException("Damaged shape-table page: its references end behind the page", cut);
    }
    final int[] shapes = new int[older];
    final int[] bytes = new int[older];
    for (int segment = 0; segment < older; segment++) {
      final PageReference reference = references.get(segment);
      if (reference.getKey() < 0 || !reference.hasHash() || !reference.getPageFragments().isEmpty()) {
        throw new IllegalStateException("Damaged shape-table page: the reference of segment " + segment
            + " has no key, no checksum, or fragments");
      }
      shapes[segment] = readCount(source, "shapes of a segment", ShapeTable.MAX_SHAPES);
      bytes[segment] = readCount(source, "shape bytes of a segment", MAX_SHAPE_BYTES);
    }
    final int own = readCount(source, "shapes of a segment", ShapeTable.MAX_SHAPES);
    requireSegment(own, source.remaining());
    final byte[] shapeBytes = new byte[(int) source.remaining()];
    source.read(shapeBytes);
    // Here and not only when the table is made: a tool that reads one page finds its damage.
    ShapeReader.requireShapes(shapeBytes, own);
    return new ShapeTablePage(references, shapes, bytes, own, shapeBytes);
  }

  /** Write what follows the envelope. */
  void write(final BytesOut<?> sink) {
    final byte[] scratch = new byte[VarInt.MAX_BYTES];
    writeCount(sink, scratch, olderShapes.length);
    SerializationType.writeReferenceBlock(sink, older);
    for (int segment = 0; segment < olderShapes.length; segment++) {
      writeCount(sink, scratch, olderShapes[segment]);
      writeCount(sink, scratch, olderBytes[segment]);
    }
    writeCount(sink, scratch, shapes);
    sink.write(shapeBytes);
  }

  private static void writeCount(final BytesOut<?> sink, final byte[] scratch, final int value) {
    sink.write(scratch, 0, VarInt.writeUnsigned(scratch, 0, value));
  }

  private static int readCount(final BytesIn<?> source, final String what, final int limit) {
    long value = 0;
    int shift = 0;
    int octet;
    do {
      requireAtMost("bytes behind a field", source.remaining(), 1, Long.MAX_VALUE);
      octet = source.readByte() & 0xFF;
      value |= (octet & 0x7FL) << shift;
      shift += 7;
    } while (octet >= 0x80 && shift <= Integer.SIZE);
    if (octet >= 0x80 || octet == 0 && shift > 7) {
      throw new IllegalStateException(
          "Damaged shape-table page: the number of " + what + " is not a varint of minimal length");
    }
    requireAtMost(what, value, 0, limit);
    return (int) value;
  }

  @Override
  public List<PageReference> getReferences() {
    return older;
  }

  @Override
  public PageReference getOrCreateReference(final int offset) {
    throw new UnsupportedOperationException("A shape-table page has no slots");
  }

  @Override
  public boolean setOrCreateReference(final int offset, final PageReference pageReference) {
    throw new UnsupportedOperationException("A shape-table page has no slots");
  }
}
