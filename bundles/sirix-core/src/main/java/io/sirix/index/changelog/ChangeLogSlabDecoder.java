package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.VarInt;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * Reads a slab back into its entries and refuses every damage FMT-227 names. Used once per slab. No
 * count is trusted for an allocation before the bytes that must follow it are known to be there.
 */
final class ChangeLogSlabDecoder {
  private final byte[] bytes;
  private int at;

  private int columns;
  private byte[] kinds = {};
  private int count;

  private int[] shapeOf = {};
  private int[] uses = {};
  private byte[] rowKinds = {};
  /** By shape: the flags before in the first half, those after in the second. */
  private byte[][] flags = {};
  private long[][] changed = {};
  private long[][] differs = {};

  private Row[] before = {};
  private Row[] after = {};
  private String[] strings = {};
  private int stringsUsed;
  private long[] lane = {};

  ChangeLogSlabDecoder(final byte[] bytes) {
    this.bytes = bytes;
  }

  ChangeLogSlab decode() {
    if (remaining() < Integer.BYTES || fixed32() != ChangeLogSlab.MAGIC
        || unsigned(Integer.MAX_VALUE) != ChangeLogSlab.FORMAT) {
      throw new IllegalStateException("Unsupported change-log slab format");
    }
    final int projection = (int) unsigned(Integer.MAX_VALUE);
    final int revision = (int) unsigned(Integer.MAX_VALUE);
    final int base = (int) unsigned(Integer.MAX_VALUE);
    if (base >= revision) {
      throw damaged();
    }
    readKinds();
    // An entry takes at least the byte of its record gap.
    count = (int) unsigned(remaining());
    List<Entry> entries = List.of();
    if (count != 0) {
      final long[] records = readRecords();
      readShapes();
      readShapeNumbers();
      allocateRows();
      readStrings();
      for (int column = 0; column < columns; column++) {
        readColumn(column);
      }
      if (stringsUsed != strings.length) {
        throw damaged();
      }
      final Entry[] read = new Entry[count];
      for (int i = 0; i < count; i++) {
        read[i] = new Entry(records[i], changed[shapeOf[i]].clone(), before[i], after[i]);
      }
      entries = Arrays.asList(read);
    }
    if (remaining() != 0) {
      throw new IllegalStateException("Trailing change-log bytes");
    }
    return new ChangeLogSlab(projection, revision, base, kinds, entries);
  }

  private void readKinds() {
    columns = (int) unsigned(65_535);
    if (columns == 0) {
      throw damaged();
    }
    final long[] stored = new long[columns];
    packed(stored, columns, 3);
    kinds = new byte[columns];
    for (int column = 0; column < columns; column++) {
      if (stored[column] == 0) {
        throw damaged();
      }
      kinds[column] = (byte) stored[column];
    }
  }

  private long[] readRecords() {
    final long[] records = new long[count];
    records[0] = unsigned(Long.MAX_VALUE);
    for (int i = 1; i < count; i++) {
      final long gap = unsigned(Long.MAX_VALUE - records[i - 1]);
      if (gap == 0) {
        throw damaged();
      }
      records[i] = records[i - 1] + gap;
    }
    return records;
  }

  private void readShapes() {
    final int shapes = (int) unsigned(count);
    if (shapes == 0) {
      throw damaged();
    }
    final long cells = (long) shapes * columns;
    final int kindsAt = lane(2L * shapes, 2);
    final int flagsAt = lane(2 * cells, 4);
    final int changedAt = lane(cells, 1);
    final int differsAt = lane(cells, 1);
    uses = new int[shapes];
    rowKinds = new byte[2 * shapes];
    flags = new byte[shapes][];
    changed = new long[shapes][];
    differs = new long[shapes][];
    for (int row = 0; row < rowKinds.length; row++) {
      rowKinds[row] = (byte) (bytes[kindsAt + (row >> 2)] >>> ((row & 3) << 1) & 3);
      if (rowKinds[row] == 3) {
        throw damaged();
      }
    }
    for (int shape = 0; shape < shapes; shape++) {
      final byte[] cellFlags = new byte[2 * columns];
      for (int cell = 0; cell < cellFlags.length; cell++) {
        final int packed = bytes[flagsAt + shape * columns + (cell >> 1)];
        cellFlags[cell] = (byte) (packed >>> ((cell & 1) << 2) & 15);
        if (cellFlags[cell] != 0 && rowKinds[2 * shape + cell / columns] == 0) {
          throw damaged();
        }
      }
      flags[shape] = cellFlags;
      changed[shape] = mask(changedAt, (long) shape * columns);
      differs[shape] = mask(differsAt, (long) shape * columns);
      for (int column = 0; column < columns; column++) {
        if (differs(shape, column) && !(carriesBefore(shape, column) && carriesAfter(shape, column))) {
          throw damaged();
        }
      }
    }
  }

  private long[] mask(final int from, final long firstBit) {
    final long[] mask = new long[columns + 63 >>> 6];
    long bit = firstBit;
    for (int column = 0; column < columns; column++, bit++) {
      mask[column >>> 6] |= (bytes[from + (int) (bit >>> 3)] >>> (bit & 7) & 1L) << column;
    }
    return mask;
  }

  private void readShapeNumbers() {
    reserveLane(count);
    packed(lane, count, bits(uses.length - 1L));
    shapeOf = new int[count];
    int used = 0;
    for (int i = 0; i < count; i++) {
      if (lane[i] > used || lane[i] >= uses.length) {
        throw damaged();
      }
      shapeOf[i] = (int) lane[i];
      uses[shapeOf[i]]++;
      used = Math.max(used, shapeOf[i] + 1);
    }
    if (used != uses.length) {
      throw damaged();
    }
  }

  private void allocateRows() {
    before = new Row[count];
    after = new Row[count];
    for (int i = 0; i < count; i++) {
      before[i] = row(shapeOf[i], 0);
      after[i] = row(shapeOf[i], 1);
    }
  }

  private Row row(final int shape, final int side) {
    final byte kind = rowKinds[2 * shape + side];
    if (kind == 0) {
      return null;
    }
    final Row row = new Row(kind == 1, columns);
    System.arraycopy(flags[shape], side * columns, row.flags, 0, columns);
    return row;
  }

  private void readStrings() {
    // The lengths take at least two bytes, and only one string can be empty.
    strings = new String[(int) unsigned(remaining())];
    if (strings.length == 0) {
      return;
    }
    numbers(strings.length, 0);
    for (int i = 0; i < strings.length; i++) {
      final long length = lane[i];
      if (length < 0 || length > remaining()) {
        throw damaged();
      }
      strings[i] = new String(bytes, at, (int) length, StandardCharsets.UTF_8);
      at += (int) length;
    }
  }

  private void readColumn(final int column) {
    long values = 0;
    for (int shape = 0; shape < uses.length; shape++) {
      if (carriesBefore(shape, column)) {
        values += uses[shape];
      }
      if (storesAfter(shape, column)) {
        values += uses[shape];
      }
    }
    if (values == 0) {
      return;
    }
    numbers(Math.toIntExact(values), 0);
    if (kinds[column] == ChangeLogSlab.STRING_SET) {
      readSets(column, (int) values);
      return;
    }
    final boolean text = kinds[column] == ChangeLogSlab.STRING;
    int next = 0;
    for (int i = 0; i < count; i++) {
      final int shape = shapeOf[i];
      if (carriesBefore(shape, column)) {
        store(before[i], column, text, lane[next++]);
      }
      if (storesAfter(shape, column)) {
        store(after[i], column, text, lane[next++]);
      } else if (carriesAfter(shape, column)) {
        after[i].numbers[column] = before[i].numbers[column];
        after[i].text[column] = before[i].text[column];
      }
    }
  }

  private void store(final Row row, final int column, final boolean text, final long value) {
    if (text) {
      row.text[column] = string(value);
    } else {
      row.numbers[column] = value;
    }
  }

  private void readSets(final int column, final int sets) {
    final int[] sizes = new int[sets];
    long members = 0;
    for (int i = 0; i < sets; i++) {
      if (lane[i] < 0 || lane[i] > Integer.MAX_VALUE) {
        throw damaged();
      }
      sizes[i] = (int) lane[i];
      members += sizes[i];
    }
    if (members != 0) {
      if (members > (long) remaining() * Byte.SIZE) {
        throw damaged(); // Each member takes at least one bit.
      }
      numbers(Math.toIntExact(members), 1);
    }
    int set = 0;
    int next = 0;
    for (int i = 0; i < count; i++) {
      final int shape = shapeOf[i];
      if (carriesBefore(shape, column)) {
        before[i].text[column] = members(next, sizes[set]);
        next += sizes[set++];
      }
      if (storesAfter(shape, column)) {
        after[i].text[column] = members(next, sizes[set]);
        next += sizes[set++];
      } else if (carriesAfter(shape, column)) {
        after[i].text[column] = before[i].text[column];
      }
    }
  }

  private String[] members(final int from, final int size) {
    final String[] members = new String[size];
    for (int i = 0; i < size; i++) {
      members[i] = string(lane[from + i]);
    }
    return members;
  }

  /** Strings are numbered by first use, so a number is at most one above the largest before it. */
  private String string(final long number) {
    if (number < 0 || number > stringsUsed || number >= strings.length) {
      throw damaged();
    }
    if (number == stringsUsed) {
      stringsUsed++;
    }
    return strings[(int) number];
  }

  private boolean carriesBefore(final int shape, final int column) {
    return ChangeLogSlab.carries(flags[shape][column], kinds[column]);
  }

  private boolean carriesAfter(final int shape, final int column) {
    return ChangeLogSlab.carries(flags[shape][columns + column], kinds[column]);
  }

  private boolean storesAfter(final int shape, final int column) {
    return carriesAfter(shape, column) && (!carriesBefore(shape, column) || differs(shape, column));
  }

  private boolean differs(final int shape, final int column) {
    return (differs[shape][column >>> 6] >>> column & 1) != 0;
  }

  private int remaining() {
    return bytes.length - at;
  }

  private int fixed32() {
    int value = 0;
    for (int i = 0; i < Integer.BYTES; i++) {
      value = value << 8 | bytes[at++] & 0xff;
    }
    return value;
  }

  /** A canonical stop-bit integer of at most {@code limit}, which is not negative. */
  private long unsigned(final long limit) {
    final long value = unsigned();
    if (value < 0 || value > limit) {
      throw damaged();
    }
    return value;
  }

  private long unsigned() {
    long value = 0;
    for (int shift = 0; shift < Long.SIZE; shift += 7) {
      if (remaining() == 0) {
        throw damaged();
      }
      final int next = bytes[at++];
      if (shift == 63 && (next & ~1) != 0) {
        throw damaged();
      }
      value |= (long) (next & 127) << shift;
      if (next >= 0) {
        if (shift != 0 && next == 0) {
          throw damaged();
        }
        return value;
      }
    }
    throw damaged();
  }

  /**
   * Step over a lane whose bytes are there and whose unused bits are zero; returns where it begins.
   */
  private int lane(final long values, final int width) {
    final long bits = values * width;
    final long length = bits + 7 >>> 3;
    if (length > remaining()) {
      throw damaged();
    }
    final int from = at;
    at += (int) length;
    final int used = (int) (bits & 7);
    if (used != 0 && (bytes[at - 1] & 0xff) >>> used != 0) {
      throw damaged();
    }
    return from;
  }

  private void packed(final long[] target, final int values, final int width) {
    BitUnpackSimd.unpack(bytes, lane(values, width), width, target, 0, values);
  }

  /** Read a number lane of {@code values} values into {@link #lane}. */
  private void numbers(final int values, final int leastWidth) {
    final long base = VarInt.zigZagDecode(unsigned());
    if (remaining() == 0) {
      throw damaged();
    }
    final int width = bytes[at++];
    if (width < leastWidth || width > Long.SIZE) {
      throw damaged();
    }
    final long divisor = width == 0
        ? 1
        : unsigned();
    if (divisor == 0) {
      throw damaged();
    }
    final int from = lane(values, width);
    reserveLane(values);
    BitUnpackSimd.unpack(bytes, from, width, lane, 0, values);
    // The largest quotient whose value still is a signed 64-bit number.
    final long limit = Long.divideUnsigned(Long.MAX_VALUE - base, divisor);
    for (int i = 0; i < values; i++) {
      final long quotient = lane[i];
      if (Long.compareUnsigned(quotient, limit) > 0) {
        throw damaged();
      }
      lane[i] = base + quotient * divisor;
    }
  }

  private void reserveLane(final int values) {
    if (values > lane.length) {
      lane = new long[values];
    }
  }

  private static int bits(final long value) {
    return Long.SIZE - Long.numberOfLeadingZeros(value);
  }

  private static IllegalStateException damaged() {
    return new IllegalStateException("Malformed change-log slab");
  }
}
