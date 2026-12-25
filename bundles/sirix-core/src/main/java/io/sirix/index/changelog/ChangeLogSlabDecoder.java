package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.VarInt;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Reads a slab back into its entries and refuses every damage FMT-237 names. Used once per slab. No
 * count is trusted for an allocation before the bytes that must follow it are known to be there.
 */
final class ChangeLogSlabDecoder {
  private static final String[] NO_STRINGS = {};

  private final byte[] bytes;
  private int at;

  private int columns;
  private byte[] kinds = {};
  private int count;

  private int shapes;
  /** The shape of each entry, then the number of entries of each shape. */
  private int[] shapeOf = {};
  // The shapes are read where they are stored.
  private int rowKindsAt;
  private int flagsAt;
  private int changedAt;
  private int differsAt;

  private Entry[] entries = {};
  /** What the rows of a slab without text columns share as their texts. */
  private Object @Nullable [] noText;
  private String[] strings = NO_STRINGS;
  private int stringsUsed;
  private long[] lane = {};

  ChangeLogSlabDecoder(final byte[] bytes) {
    this.bytes = bytes;
  }

  ChangeLogSlab decode() {
    if (fixed32() != ChangeLogSlab.MAGIC || unsigned(Integer.MAX_VALUE) != ChangeLogSlab.FORMAT) {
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
    if (count != 0) {
      final int recordsAt = checkRecords();
      checkShapes();
      readShapeNumbers();
      createEntries(recordsAt);
      readStrings();
      for (int column = 0; column < columns; column++) {
        readColumn(column);
      }
      if (stringsUsed != strings.length) {
        throw damaged();
      }
    }
    if (remaining() != 0) {
      throw new IllegalStateException("Trailing change-log bytes");
    }
    return ChangeLogSlab.owning(projection, revision, base, kinds, List.of(entries));
  }

  private void readKinds() {
    columns = (int) unsigned(65_535);
    if (columns == 0) {
      throw damaged();
    }
    final int from = lane(columns, 3);
    kinds = new byte[columns];
    boolean text = false;
    for (int column = 0; column < columns; column++) {
      final int bit = 3 * column;
      final int first = from + (bit >>> 3);
      int kind = (bytes[first] & 0xff) >>> (bit & 7);
      if ((bit & 7) > 5) {
        kind |= bytes[first + 1] << (Byte.SIZE - (bit & 7));
      }
      kinds[column] = (byte) (kind & 7);
      if (kinds[column] == 0) {
        throw damaged();
      }
      text |= kinds[column] == ChangeLogSlab.STRING || kinds[column] == ChangeLogSlab.STRING_SET;
    }
    if (!text) {
      noText = new Object[columns];
    }
  }

  /** Step over the record keys; returns where they begin. */
  private int checkRecords() {
    final int from = at;
    long record = unsigned(Long.MAX_VALUE);
    for (int i = 1; i < count; i++) {
      final long gap = unsigned(Long.MAX_VALUE - record);
      if (gap == 0) {
        throw damaged();
      }
      record += gap;
    }
    return from;
  }

  private void checkShapes() {
    shapes = (int) unsigned(count);
    if (shapes == 0) {
      throw damaged();
    }
    final long cells = (long) shapes * columns;
    rowKindsAt = lane(2L * shapes, 2);
    flagsAt = lane(2 * cells, 4);
    changedAt = lane(cells, 1);
    differsAt = lane(cells, 1);
    for (int shape = 0; shape < shapes; shape++) {
      final int before = rowKind(shape, 0);
      final int after = rowKind(shape, 1);
      if (before == 3 || after == 3) {
        throw damaged();
      }
      for (int column = 0; column < columns; column++) {
        final int old = flags(shape, column);
        final int now = flags(shape, columns + column);
        if ((before == 0 && old != 0) || (after == 0 && now != 0) || (differs(shape, column)
            && !(ChangeLogSlab.carries(old, kinds[column]) && ChangeLogSlab.carries(now, kinds[column])))) {
          throw damaged();
        }
      }
    }
  }

  private int rowKind(final int shape, final int side) {
    return bytes[rowKindsAt + (shape >> 1)] >>> (((shape & 1) << 2) + (side << 1)) & 3;
  }

  /** The flags of a cell; those after the change follow the columns before it. */
  private int flags(final int shape, final int cell) {
    return bytes[flagsAt + shape * columns + (cell >> 1)] >>> ((cell & 1) << 2) & 15;
  }

  private boolean differs(final int shape, final int column) {
    return bit(differsAt, shape, column) != 0;
  }

  private long bit(final int from, final int shape, final int column) {
    final long bit = (long) shape * columns + column;
    return bytes[from + (int) (bit >>> 3)] >>> (bit & 7) & 1L;
  }

  private void readShapeNumbers() {
    // Most columns have a value before and after each change.
    reserveLane(Math.multiplyExact(2, count));
    packed(lane, count, bits(shapes - 1L));
    shapeOf = new int[count + shapes];
    int used = 0;
    for (int i = 0; i < count; i++) {
      if (lane[i] > used || lane[i] >= shapes) {
        throw damaged();
      }
      shapeOf[i] = (int) lane[i];
      shapeOf[count + shapeOf[i]]++;
      used = Math.max(used, shapeOf[i] + 1);
    }
    if (used != shapes) {
      throw damaged();
    }
  }

  /** Entries with their flags. The columns fill in the values of their rows. */
  private void createEntries(final int recordsAt) {
    final int behind = at;
    at = recordsAt;
    // Entries of one shape share its mask, which nobody changes in a stored slab.
    final long[] @Nullable [] masks = shapes == count
        ? null
        : new long[shapes][];
    entries = new Entry[count];
    long record = 0;
    for (int i = 0; i < count; i++) {
      final int shape = shapeOf[i];
      long[] mask = masks == null
          ? null
          : masks[shape];
      if (mask == null) {
        mask = new long[(columns + 63) >>> 6];
        for (int column = 0; column < columns; column++) {
          mask[column >>> 6] |= bit(changedAt, shape, column) << column;
        }
        if (masks != null) {
          masks[shape] = mask;
        }
      }
      record += unsigned();
      entries[i] = new Entry(record, mask, row(shape, 0), row(shape, 1));
    }
    at = behind;
  }

  private @Nullable Row row(final int shape, final int side) {
    final int kind = rowKind(shape, side);
    if (kind == 0) {
      return null;
    }
    final Row row = noText == null
        ? new Row(kind == 1, columns)
        : new Row(kind == 1, columns, noText);
    for (int column = 0; column < columns; column++) {
      row.flags[column] = (byte) flags(shape, side * columns + column);
    }
    return row;
  }

  private void readStrings() {
    // The lengths take at least two bytes, and only one string can be empty.
    final int number = (int) unsigned(remaining());
    if (number == 0) {
      return;
    }
    strings = new String[number];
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
    for (int shape = 0; shape < shapes; shape++) {
      if (carriesBefore(shape, column)) {
        values += shapeOf[count + shape];
      }
      if (storesAfter(shape, column)) {
        values += shapeOf[count + shape];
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
        store(before(i), column, text, lane[next++]);
      }
      if (storesAfter(shape, column)) {
        store(after(i), column, text, lane[next++]);
      } else if (carriesAfter(shape, column)) {
        after(i).numbers[column] = before(i).numbers[column];
        after(i).text[column] = before(i).text[column];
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
    // Each member takes at least one bit behind the three bytes that begin their lane.
    final long limit = Math.min(Integer.MAX_VALUE, Math.max(0, remaining() - 3L) * Byte.SIZE);
    final int[] sizes = new int[sets];
    long members = 0;
    for (int i = 0; i < sets; i++) {
      members += lane[i];
      // The sum was at most 2^31 before, so that it overflows into the negative numbers only.
      if (lane[i] < 0 || members < 0 || members > limit) {
        throw damaged();
      }
      sizes[i] = (int) lane[i];
    }
    if (members != 0) {
      numbers((int) members, 1);
    }
    int set = 0;
    int next = 0;
    for (int i = 0; i < count; i++) {
      final int shape = shapeOf[i];
      if (carriesBefore(shape, column)) {
        before(i).text[column] = members(next, sizes[set]);
        next += sizes[set++];
      }
      if (storesAfter(shape, column)) {
        after(i).text[column] = members(next, sizes[set]);
        next += sizes[set++];
      } else if (carriesAfter(shape, column)) {
        after(i).text[column] = before(i).text[column];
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

  private Row before(final int entry) {
    return Objects.requireNonNull(entries[entry].before());
  }

  private Row after(final int entry) {
    return Objects.requireNonNull(entries[entry].after());
  }

  private boolean carriesBefore(final int shape, final int column) {
    return ChangeLogSlab.carries(flags(shape, column), kinds[column]);
  }

  private boolean carriesAfter(final int shape, final int column) {
    return ChangeLogSlab.carries(flags(shape, columns + column), kinds[column]);
  }

  private boolean storesAfter(final int shape, final int column) {
    return carriesAfter(shape, column) && (!carriesBefore(shape, column) || differs(shape, column));
  }

  private int remaining() {
    return bytes.length - at;
  }

  private int fixed32() {
    int value = 0;
    for (int i = 0; i < Integer.BYTES; i++) {
      value = value << 8 | next();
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
    // The tenth byte holds bit 63 alone, so that it is the last one or damaged.
    for (int shift = 0;; shift += 7) {
      final int next = next();
      if (shift == 63 && (next & ~1) != 0) {
        throw damaged();
      }
      value |= (next & 127L) << shift;
      if ((next & 128) == 0) {
        if (shift != 0 && next == 0) {
          throw damaged();
        }
        return value;
      }
    }
  }

  private int next() {
    if (remaining() == 0) {
      throw damaged();
    }
    return bytes[at++] & 0xff;
  }

  /**
   * Step over a lane whose bytes are there and whose unused bits are zero; returns where it begins.
   */
  private int lane(final long values, final int width) {
    final long bits = values * width;
    final long length = (bits + 7) >>> 3;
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
    final int width = next();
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
    lane = LongArrays.ensureCapacity(lane, values, 0);
  }

  private static int bits(final long value) {
    return Long.SIZE - Long.numberOfLeadingZeros(value);
  }

  private static IllegalStateException damaged() {
    return new IllegalStateException("Malformed change-log slab");
  }
}
