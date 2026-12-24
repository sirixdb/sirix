package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.VarInt;
import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.objects.Object2IntOpenCustomHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Writes the entries of one slab as columns (FMT-227). Used once per slab. */
final class ChangeLogSlabEncoder {
  /**
   * Cell flags in the low half of a shape cell are those before the change, in the high half after
   * it.
   */
  private static final int AFTER = 4;
  private static final int CHANGED = 1;
  private static final int DIFFERS = 2;
  /** Shapes that are searched one by one; more than these get a map. */
  private static final int SEARCHED_SHAPES = 8;

  private final ChangeLogSlab slab;
  private final byte[] kinds;
  private final List<Entry> entries;
  private final Output out;

  private final List<byte[]> shapes = new ArrayList<>(2);
  private @Nullable Object2IntOpenCustomHashMap<byte[]> shapeNumbers;
  private final int[] shapeOf;
  /** The numbers of the strings, or null if no column holds text. */
  private final @Nullable Object2IntOpenHashMap<String> strings;
  private final List<byte[]> stringBytes;
  private long[] lane;
  private int laneSize;

  ChangeLogSlabEncoder(final ChangeLogSlab slab) {
    this.slab = slab;
    kinds = slab.kinds();
    entries = slab.entries();
    shapeOf = new int[entries.size()];
    lane = new long[Math.max(kinds.length, 2 * entries.size())];
    out = new Output(48 + kinds.length * 3 + entries.size() * Integer.BYTES);
    boolean text = false;
    for (final byte kind : kinds) {
      text |= kind == ChangeLogSlab.STRING || kind == ChangeLogSlab.STRING_SET;
    }
    if (text && !entries.isEmpty()) {
      strings = new Object2IntOpenHashMap<>();
      strings.defaultReturnValue(-1);
      stringBytes = new ArrayList<>();
    } else {
      strings = null;
      stringBytes = List.of();
    }
  }

  byte[] encode() {
    out.fixed32(ChangeLogSlab.MAGIC);
    out.unsigned(ChangeLogSlab.FORMAT);
    out.unsigned(slab.projection());
    out.unsigned(slab.revision());
    out.unsigned(slab.baseRevision());
    out.unsigned(kinds.length);
    for (int column = 0; column < kinds.length; column++) {
      lane[column] = kinds[column];
    }
    out.packed(lane, kinds.length, 3);
    out.unsigned(entries.size());
    if (!entries.isEmpty()) {
      writeRecords();
      writeShapes();
      if (strings == null) {
        writeStrings();
        writeColumns(out);
      } else {
        // The strings come first in the slab but are numbered by the columns behind them.
        final Output columns = new Output(entries.size() * Integer.BYTES + 16);
        writeColumns(columns);
        writeStrings();
        out.bytes(columns.bytes, columns.size);
      }
    }
    return out.size == out.bytes.length
        ? out.bytes
        : Arrays.copyOf(out.bytes, out.size);
  }

  private void writeColumns(final Output columns) {
    for (int column = 0; column < kinds.length; column++) {
      writeColumn(columns, column);
    }
  }

  private void writeRecords() {
    long previous = 0;
    for (int i = 0, count = entries.size(); i < count; i++) {
      final long record = entries.get(i).record();
      out.unsigned(record - previous);
      previous = record;
    }
  }

  private void writeShapes() {
    final int columns = kinds.length;
    // Row kinds, then a byte of flags per column, then a byte of masks per column.
    final byte[] shape = new byte[1 + 2 * columns];
    for (int i = 0; i < shapeOf.length; i++) {
      describe(entries.get(i), shape);
      shapeOf[i] = shapeNumber(shape);
    }
    final int count = shapes.size();
    out.unsigned(count);
    final int kindsAt = out.zeros((count + 1L) / 2);
    final int flagsAt = out.zeros((long) count * columns);
    final int changedAt = out.zeros(((long) count * columns + 7) / 8);
    final int differsAt = out.zeros(((long) count * columns + 7) / 8);
    final byte[] bytes = out.bytes;
    for (int number = 0; number < count; number++) {
      final byte[] source = shapes.get(number);
      bytes[kindsAt + (number >> 1)] |= (byte) (source[0] << ((number & 1) << 2));
      final int before = flagsAt + number * columns;
      long bit = (long) number * columns;
      for (int column = 0; column < columns; column++, bit++) {
        final int flags = source[1 + column];
        bytes[before + (column >> 1)] |= (byte) ((flags & 15) << ((column & 1) << 2));
        final int after = columns + column;
        bytes[before + (after >> 1)] |= (byte) ((flags >>> AFTER & 15) << ((after & 1) << 2));
        final int masks = source[1 + columns + column];
        bytes[changedAt + (int) (bit >>> 3)] |= (byte) ((masks & CHANGED) << (bit & 7));
        bytes[differsAt + (int) (bit >>> 3)] |= (byte) ((masks & DIFFERS) >> 1 << (bit & 7));
      }
    }
    for (int i = 0; i < shapeOf.length; i++) {
      lane[i] = shapeOf[i];
    }
    out.packed(lane, shapeOf.length, bits(count - 1L));
  }

  // The map compares its array keys by content through its hash strategy.
  @SuppressWarnings("UndefinedEquals")
  private int shapeNumber(final byte[] shape) {
    final Object2IntOpenCustomHashMap<byte[]> numbers = shapeNumbers;
    if (numbers == null) {
      for (int number = shapes.size() - 1; number >= 0; number--) {
        if (Arrays.equals(shapes.get(number), shape)) {
          return number;
        }
      }
    } else {
      final int number = numbers.getInt(shape);
      if (number >= 0) {
        return number;
      }
    }
    final int number = shapes.size();
    final byte[] kept = shape.clone();
    shapes.add(kept);
    if (numbers != null) {
      numbers.put(kept, number);
    } else if (shapes.size() > SEARCHED_SHAPES) {
      final Object2IntOpenCustomHashMap<byte[]> created = new Object2IntOpenCustomHashMap<>(ByteArrays.HASH_STRATEGY);
      created.defaultReturnValue(-1);
      for (int i = 0; i < shapes.size(); i++) {
        created.put(shapes.get(i), i);
      }
      shapeNumbers = created;
    }
    return number;
  }

  private void describe(final Entry entry, final byte[] shape) {
    final Row before = entry.before();
    final Row after = entry.after();
    shape[0] = (byte) (kind(before) | kind(after) << 2);
    final long[] changed = entry.changed();
    final int columns = kinds.length;
    for (int column = 0; column < columns; column++) {
      final int old = before == null
          ? 0
          : before.flags[column];
      final int now = after == null
          ? 0
          : after.flags[column];
      if (((old | now) & ~15) != 0) {
        throw new IllegalArgumentException("Unknown change-log cell flags");
      }
      shape[1 + column] = (byte) (old | now << AFTER);
      int masks = (int) (changed[column >>> 6] >>> column) & CHANGED;
      if (before != null && after != null && ChangeLogSlab.carries(old, kinds[column])
          && ChangeLogSlab.carries(now, kinds[column]) && !sameValue(before, after, column)) {
        masks |= DIFFERS;
      }
      shape[1 + columns + column] = (byte) masks;
    }
  }

  private static int kind(final @Nullable Row row) {
    if (row == null) {
      return 0;
    }
    return row.object
        ? 1
        : 2;
  }

  private boolean sameValue(final Row before, final Row after, final int column) {
    return switch (kinds[column]) {
      case ChangeLogSlab.STRING -> before.text[column].equals(after.text[column]);
      case ChangeLogSlab.STRING_SET -> Arrays.equals((String[]) before.text[column], (String[]) after.text[column]);
      default -> before.numbers[column] == after.numbers[column];
    };
  }

  private void writeColumn(final Output columns, final int column) {
    final byte kind = kinds[column];
    laneSize = 0;
    for (int i = 0; i < shapeOf.length; i++) {
      final byte[] shape = shapes.get(shapeOf[i]);
      final int flags = shape[1 + column];
      final boolean before = ChangeLogSlab.carries(flags & 15, kind);
      if (before) {
        collect(Objects.requireNonNull(entries.get(i).before()), column, kind);
      }
      if (ChangeLogSlab.carries(flags >>> AFTER & 15, kind)
          && (!before || (shape[1 + kinds.length + column] & DIFFERS) != 0)) {
        collect(Objects.requireNonNull(entries.get(i).after()), column, kind);
      }
    }
    if (laneSize == 0) {
      return;
    }
    columns.numbers(lane, laneSize, 0);
    if (kind == ChangeLogSlab.STRING_SET) {
      writeSets(columns, column);
    }
  }

  private void collect(final Row row, final int column, final byte kind) {
    lane[laneSize++] = switch (kind) {
      case ChangeLogSlab.STRING -> number((String) row.text[column]);
      case ChangeLogSlab.STRING_SET -> ((String[]) row.text[column]).length;
      default -> row.numbers[column];
    };
  }

  /** The members of the sets whose sizes were just written, in the same order. */
  private void writeSets(final Output columns, final int column) {
    laneSize = 0;
    for (int i = 0; i < shapeOf.length; i++) {
      final byte[] shape = shapes.get(shapeOf[i]);
      final int flags = shape[1 + column];
      final boolean before = ChangeLogSlab.carries(flags & 15, ChangeLogSlab.STRING_SET);
      if (before) {
        collectMembers((String[]) Objects.requireNonNull(entries.get(i).before()).text[column]);
      }
      if (ChangeLogSlab.carries(flags >>> AFTER & 15, ChangeLogSlab.STRING_SET)
          && (!before || (shape[1 + kinds.length + column] & DIFFERS) != 0)) {
        collectMembers((String[]) Objects.requireNonNull(entries.get(i).after()).text[column]);
      }
    }
    if (laneSize != 0) {
      // Width 0 would let a few damaged bytes claim any number of members.
      columns.numbers(lane, laneSize, 1);
    }
  }

  private void collectMembers(final String[] members) {
    final int needed = Math.addExact(laneSize, members.length);
    if (needed > lane.length) {
      lane = Arrays.copyOf(lane, (int) Math.min(Integer.MAX_VALUE - 8L, Math.max(needed, 2L * lane.length)));
    }
    for (final String member : members) {
      lane[laneSize++] = number(member);
    }
  }

  private int number(final String text) {
    final Object2IntOpenHashMap<String> numbers = Objects.requireNonNull(strings);
    int number = numbers.getInt(Objects.requireNonNull(text));
    if (number < 0) {
      number = stringBytes.size();
      numbers.put(text, number);
      stringBytes.add(text.getBytes(StandardCharsets.UTF_8));
    }
    return number;
  }

  private void writeStrings() {
    final int count = stringBytes.size();
    out.unsigned(count);
    if (count == 0) {
      return;
    }
    if (count > lane.length) {
      lane = new long[count];
    }
    for (int i = 0; i < count; i++) {
      lane[i] = stringBytes.get(i).length;
    }
    out.numbers(lane, count, 0);
    for (final byte[] text : stringBytes) {
      out.bytes(text, text.length);
    }
  }

  private static int bits(final long value) {
    return Long.SIZE - Long.numberOfLeadingZeros(value);
  }

  /** A growing byte array with the encodings of FMT-227. */
  private static final class Output {
    private byte[] bytes;
    private int size;

    Output(final int capacity) {
      bytes = new byte[capacity];
    }

    private void reserve(final long count) {
      final long needed = size + count;
      if (needed > Integer.MAX_VALUE - 8L) {
        throw new IllegalStateException("Change-log slab exceeds " + (Integer.MAX_VALUE - 8L) + " bytes");
      }
      if (needed > bytes.length) {
        bytes = Arrays.copyOf(bytes, (int) Math.min(Integer.MAX_VALUE - 8L, Math.max(needed, 2L * bytes.length)));
      }
    }

    /** Room for {@code count} zero bytes; returns where they begin. */
    int zeros(final long count) {
      reserve(count);
      final int at = size;
      size += (int) count;
      return at;
    }

    void fixed32(final int value) {
      final int at = zeros(Integer.BYTES);
      for (int i = 0; i < Integer.BYTES; i++) {
        bytes[at + i] = (byte) (value >>> (24 - 8 * i));
      }
    }

    void unsigned(final long value) {
      reserve(VarInt.MAX_BYTES);
      size = VarInt.writeUnsigned(bytes, size, value);
    }

    void bytes(final byte[] source, final int count) {
      final int at = zeros(count); // may replace the array
      System.arraycopy(source, 0, bytes, at, count);
    }

    void packed(final long[] values, final int count, final int width) {
      final int at = zeros((count * (long) width + 7) / 8); // may replace the array
      BitUnpackSimd.pack(values, 0, count, width, bytes, at);
    }

    /** A number lane: base, width, divisor and quotients. Overwrites {@code values}. */
    void numbers(final long[] values, final int count, final int leastWidth) {
      long base = Long.MAX_VALUE;
      for (int i = 0; i < count; i++) {
        base = Math.min(base, values[i]);
      }
      long largest = 0;
      long divisor = 0;
      for (int i = 0; i < count; i++) {
        final long distance = values[i] - base;
        values[i] = distance;
        if (Long.compareUnsigned(distance, largest) > 0) {
          largest = distance;
        }
        if (divisor != 1) {
          divisor = commonDivisor(distance, divisor);
        }
      }
      if (divisor > 1 || divisor < 0) {
        for (int i = 0; i < count; i++) {
          values[i] = Long.divideUnsigned(values[i], divisor);
        }
        largest = Long.divideUnsigned(largest, divisor);
      }
      final int width = Math.max(leastWidth, bits(largest));
      unsigned(VarInt.zigZagEncode(base));
      final int at = zeros(1);
      bytes[at] = (byte) width;
      if (width != 0) {
        unsigned(divisor == 0
            ? 1
            : divisor);
        packed(values, count, width);
      }
    }

    /** Of two unsigned numbers; that of 0 and any number is the number. */
    private static long commonDivisor(final long left, final long right) {
      long a = left;
      long b = right;
      while (b != 0) {
        final long rest = Long.remainderUnsigned(a, b);
        a = b;
        b = rest;
      }
      return a;
    }
  }
}
