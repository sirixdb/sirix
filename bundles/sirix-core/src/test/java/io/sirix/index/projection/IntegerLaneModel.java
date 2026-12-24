/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionColumnStore.ColumnSegmentFetcher;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.index.projection.ProjectionIndexHOTStorage.RowGroupDirectory;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.TreeSet;

/**
 * The integer lane of FMT-231 written from the requirement alone, one bit and one big integer at a
 * time: what the production writer has to emit, and what its readers have to return.
 */
final class IntegerLaneModel {

  static final int DIVISOR = 66;
  static final int DICTIONARY = 67;
  /** Segment header, flags, bounds and presence marker in front of a lane without presence words. */
  static final int LANE_OFFSET = 24;
  private static final int HEAD_BYTES = 9;

  private IntegerLaneModel() {}

  /** A row group of one column; {@code present} is null when every row has a value. */
  record Column(byte kind, long[] values, boolean[] present) {
    Column {
      if (present != null && present.length != values.length) {
        throw new IllegalArgumentException("one presence flag per row");
      }
    }

    static Column of(final long... values) {
      return new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG, values, null);
    }

    boolean has(final int row) {
      return present == null || present[row];
    }

    ProjectionIndexRowGroupPage page() {
      final ProjectionIndexRowGroupPage page = new ProjectionIndexRowGroupPage(new byte[] {kind});
      final boolean[] none = new boolean[1];
      for (int row = 0; row < values.length; row++) {
        page.appendRow(row + 1L, new long[] {values[row]}, none, new String[1], new boolean[] {has(row)}, none, none,
            none);
      }
      return page;
    }

    EncodedRowGroup encoded() {
      return ProjectionIndexColumnSegmentCodec.encode(page().serialize());
    }

    byte[] body() {
      return bodyOf(encoded());
    }

    /** The cells as the page holds them, rows without a value included. */
    long[] cells() {
      return Arrays.copyOf(page().numericColumn(0), values.length);
    }

    /** Bytes of the segment in front of the lane. */
    int laneOffset() {
      final byte marker = body()[LANE_OFFSET - 1];
      return LANE_OFFSET + (marker == 2
          ? (values.length + 63) / 64 * Long.BYTES
          : 0);
    }

    byte[] lane() {
      final byte[] body = body();
      return Arrays.copyOfRange(body, laneOffset(), body.length);
    }
  }

  static byte[] bodyOf(final EncodedRowGroup encoded) {
    final int body = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(0);
    for (int i = 0; i < encoded.columnSegmentIds().length; i++) {
      if (encoded.columnSegmentIds()[i] == body) {
        return encoded.segments()[i];
      }
    }
    throw new AssertionError("no BODY segment");
  }

  /** The lane a 1.0 writer emits for {@code cells} behind {@code laneOffset} bytes of segment. */
  static byte[] lane(final long[] cells, final int laneOffset) {
    final byte[] plain = plain(cells);
    if (cells.length < 64 || (plain[HEAD_BYTES - 1] & 0xFF) == Long.SIZE) {
      return plain;
    }
    byte[] shortest = null;
    for (final byte[] candidate : new byte[][] {divisor(cells), dictionary(cells)}) {
      if (candidate != null && (shortest == null || candidate.length < shortest.length)) {
        shortest = candidate;
      }
    }
    return shortest != null && 10 * (laneOffset + shortest.length) <= 9 * (laneOffset + plain.length)
        ? shortest
        : plain;
  }

  static byte[] plain(final long[] cells) {
    final long base = Arrays.stream(cells).min().orElseThrow();
    final BigInteger[] codes = new BigInteger[cells.length];
    int width = 0;
    for (int row = 0; row < cells.length; row++) {
      codes[row] = BigInteger.valueOf(cells[row]).subtract(BigInteger.valueOf(base));
      width = Math.max(width, codes[row].bitLength());
    }
    width = width > 56
        ? 64
        : width;
    return concat(head(base, width), pack(codes, width));
  }

  /** The divisor form, or null where a limit forbids it. */
  static byte[] divisor(final long[] cells) {
    final long base = Arrays.stream(cells).min().orElseThrow();
    BigInteger divisor = BigInteger.ZERO;
    for (final long cell : cells) {
      divisor = divisor.gcd(BigInteger.valueOf(cell).subtract(BigInteger.valueOf(base)));
    }
    if (divisor.compareTo(BigInteger.TWO) < 0 || divisor.bitLength() > 63) {
      return null;
    }
    final BigInteger[] codes = new BigInteger[cells.length];
    int width = 0;
    for (int row = 0; row < cells.length; row++) {
      codes[row] = BigInteger.valueOf(cells[row]).subtract(BigInteger.valueOf(base)).divide(divisor);
      width = Math.max(width, codes[row].bitLength());
    }
    return width > 28
        ? null
        : concat(head(base, DIVISOR), littleEndian(divisor.longValueExact()), new byte[] {(byte) width},
            pack(codes, width));
  }

  /** The dictionary form, or null where a limit forbids it. */
  static byte[] dictionary(final long[] cells) {
    final TreeSet<Long> distinct = new TreeSet<>();
    for (final long cell : cells) {
      distinct.add(cell);
    }
    if (distinct.size() < 2 || distinct.size() > Math.min(256, cells.length / 4)) {
      return null;
    }
    final List<Long> entries = new ArrayList<>(distinct);
    final BigInteger[] codes = new BigInteger[cells.length];
    for (int row = 0; row < cells.length; row++) {
      codes[row] = BigInteger.valueOf(entries.indexOf(cells[row]));
    }
    byte[] lane = concat(head(entries.getFirst(), DICTIONARY), new byte[] {(byte) (entries.size() - 1)});
    for (final long entry : entries.subList(1, entries.size())) {
      lane = concat(lane, littleEndian(entry));
    }
    return concat(lane, pack(codes, BigInteger.valueOf(entries.size() - 1L).bitLength()));
  }

  private static byte[] head(final long base, final int selector) {
    return concat(littleEndian(base), new byte[] {(byte) selector});
  }

  private static byte[] littleEndian(final long value) {
    final byte[] bytes = new byte[Long.BYTES];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (value >>> 8 * i);
    }
    return bytes;
  }

  private static byte[] pack(final BigInteger[] codes, final int width) {
    final BitSet bits = new BitSet();
    for (int row = 0; row < codes.length; row++) {
      for (int bit = 0; bit < width; bit++) {
        bits.set(row * width + bit, codes[row].testBit(bit));
      }
    }
    return Arrays.copyOf(bits.toByteArray(), (codes.length * width + 7) / 8);
  }

  static byte[] concat(final byte[]... parts) {
    int length = 0;
    for (final byte[] part : parts) {
      length += part.length;
    }
    final byte[] all = new byte[length];
    int at = 0;
    for (final byte[] part : parts) {
      System.arraycopy(part, 0, all, at, part.length);
      at += part.length;
    }
    return all;
  }

  /** The row groups as a column store whose segments are fetched from memory. */
  record Store(ProjectionColumnStore columns, ColumnSegmentFetcher fetcher) {
    static Store of(final List<EncodedRowGroup> rowGroups) {
      final List<byte[]> pages = new ArrayList<>();
      final List<RowGroupDirectory> directories = new ArrayList<>();
      for (int group = 0; group < rowGroups.size(); group++) {
        final EncodedRowGroup encoded = rowGroups.get(group);
        final long[] offsets = new long[encoded.segments().length];
        for (int i = 0; i < offsets.length; i++) {
          offsets[i] = pages.size() + 1L;
          pages.add(encoded.segments()[i]);
        }
        directories.add(new RowGroupDirectory(group + 1, encoded.descriptor(), encoded.columnSegmentIds(), offsets,
            new byte[offsets.length][]));
      }
      return new Store(new ProjectionColumnStore(directories),
          wanted -> Arrays.stream(wanted).mapToObj(offset -> pages.get((int) offset - 1)).toArray(byte[][]::new));
    }
  }
}
