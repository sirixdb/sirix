package io.sirix.index.changelog;

import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.page.pax.HeapBits;
import io.sirix.page.pax.VarInt;
import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;
import it.unimi.dsi.fastutil.objects.Object2IntOpenCustomHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Writes the entries of one slab as columns (FMT-237). Used once per slab. */
final class ChangeLogSlabEncoder {
  /**
   * Cell flags in the low half of a shape cell are those before the change, in the high half after
   * it.
   */
  private static final int AFTER = 4;
  private static final int CHANGED = 1;
  private static final int DIFFERS = 2;
  /** The value before the change goes into the lane of the column. */
  private static final int STORE_BEFORE = 1;
  /** The value after the change goes into the lane of the column. */
  private static final int STORE_AFTER = 2;
  /** The largest array every VM can allocate. */
  private static final int MAX_BYTES = Integer.MAX_VALUE - 8;

  private final ChangeLogSlab slab;
  private final byte[] kinds;
  private final List<Entry> entries;
  private final Output out;

  private final List<byte[]> shapes = new ArrayList<>(2);
  /** The numbers of the shapes, from the second one on. */
  private @Nullable Object2IntOpenCustomHashMap<byte[]> shapeNumbers;
  private final int[] shapeOf;
  /** What each column stores of the entries of each shape, column by column; empty for one shape. */
  private byte[] stored = {};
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
    out = new Output(64 + entries.size(), MAX_BYTES);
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
        final Output columns = new Output(64 + entries.size(), MAX_BYTES);
        writeColumns(columns);
        writeStrings();
        out.bytes(columns.bytes, columns.size);
      }
    }
    return out.written();
  }

  private void writeColumns(final Output columns) {
    for (int column = 0; column < kinds.length; column++) {
      writeColumn(columns, column);
    }
  }

  private void writeRecords() {
    long previous = 0;
    for (int i = 0, count = entries.size(); i < count; i++) {
      final long recordKey = entries.get(i).record();
      out.unsigned(recordKey - previous);
      previous = recordKey;
    }
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void writeShapes() {
    final int columns = kinds.length;
    // Row kinds, then a byte of flags per column, then a byte of masks per column.
    byte[] shape = null;
    for (int i = 0; i < shapeOf.length; i++) {
      if (shape == null) {
        shape = new byte[1 + 2 * columns];
      }
      describe(entries.get(i), shape);
      int number = shapeNumber(shape);
      if (number < 0) {
        number = shapes.size();
        shapes.add(shape);
        shape = null;
      }
      shapeOf[i] = number;
    }
    final int count = shapes.size();
    if (count != 1) {
      stored = new byte[Math.multiplyExact(count, columns)];
    }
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
      int changed = 0;
      int differs = 0;
      for (int column = 0; column < columns; column++, bit++) {
        final int flags = source[1 + column];
        bytes[before + (column >> 1)] |= (byte) ((flags & 15) << ((column & 1) << 2));
        final int after = columns + column;
        bytes[before + (after >> 1)] |= (byte) ((flags >>> AFTER & 15) << ((after & 1) << 2));
        final int masks = source[1 + columns + column];
        changed |= (masks & CHANGED) << (bit & 7);
        differs |= (masks & DIFFERS) >> 1 << (bit & 7);
        if ((bit & 7) == 7 || column == columns - 1) {
          bytes[changedAt + (int) (bit >>> 3)] |= (byte) changed;
          bytes[differsAt + (int) (bit >>> 3)] |= (byte) differs;
          changed = 0;
          differs = 0;
        }
        if (count != 1) {
          stored[column * count + number] = (byte) stored(source, column);
        }
      }
    }
    for (int i = 0; i < shapeOf.length; i++) {
      lane[i] = shapeOf[i];
    }
    out.packed(lane, shapeOf.length, bits(count - 1L));
  }

  /** The number of a shape, or -1 if it is new; it then has the next one. */
  private int shapeNumber(final byte[] shape) {
    if (shapes.isEmpty()) {
      return -1;
    }
    Object2IntOpenCustomHashMap<byte[]> numbers = shapeNumbers;
    if (numbers == null) {
      // Most slabs have one shape and need no map.
      if (Arrays.equals(shape, shapes.get(0))) {
        return 0;
      }
      numbers = new Object2IntOpenCustomHashMap<>(ByteArrays.HASH_STRATEGY);
      numbers.defaultReturnValue(-1);
      numbers.put(shapes.get(0), 0);
      shapeNumbers = numbers;
    }
    return numbers.putIfAbsent(shape, shapes.size());
  }

  /**
   * What a column stores of the entries of a shape: of {@link #STORE_BEFORE} and
   * {@link #STORE_AFTER}.
   */
  private int stored(final byte[] shape, final int column) {
    final int flags = shape[1 + column];
    final int before = ChangeLogSlab.carries(flags & 15, kinds[column])
        ? STORE_BEFORE
        : 0;
    return ChangeLogSlab.carries(flags >>> AFTER & 15, kinds[column])
        && (before == 0 || (shape[1 + kinds.length + column] & DIFFERS) != 0)
            ? before | STORE_AFTER
            : before;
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
    final int cells = column * shapes.size();
    final int only = stored(shapes.get(0), column);
    for (int i = 0; i < shapeOf.length; i++) {
      final int cell = stored.length == 0
          ? only
          : stored[cells + shapeOf[i]];
      if ((cell & STORE_BEFORE) != 0) {
        collect(Objects.requireNonNull(entries.get(i).before()), column, kind);
      }
      if ((cell & STORE_AFTER) != 0) {
        collect(Objects.requireNonNull(entries.get(i).after()), column, kind);
      }
    }
    if (laneSize == 0) {
      return;
    }
    columns.numbers(lane, laneSize, 0);
    if (kind == ChangeLogSlab.STRING_SET) {
      writeSets(columns, column, only);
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
  private void writeSets(final Output columns, final int column, final int only) {
    laneSize = 0;
    final int cells = column * shapes.size();
    for (int i = 0; i < shapeOf.length; i++) {
      final int cell = stored.length == 0
          ? only
          : stored[cells + shapeOf[i]];
      if ((cell & STORE_BEFORE) != 0) {
        collectMembers((String[]) Objects.requireNonNull(entries.get(i).before()).text[column]);
      }
      if ((cell & STORE_AFTER) != 0) {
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
    lane = LongArrays.grow(lane, needed, laneSize);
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
    lane = LongArrays.ensureCapacity(lane, count, 0);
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

  /** A growing byte array with the encodings of FMT-237. */
  static final class Output {
    private static final VarHandle BIG_ENDIAN_INT =
        MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN).withInvokeExactBehavior();

    private final int limit;
    private byte[] bytes;
    private int size;

    /** Refuses to grow beyond {@code limit} bytes. */
    Output(final int capacity, final int limit) {
      bytes = new byte[capacity];
      this.limit = limit;
    }

    private void reserve(final long count) {
      final long needed = size + count;
      if (needed > limit) {
        throw new IllegalStateException("Change-log slab exceeds " + limit + " bytes");
      }
      if (needed > bytes.length) {
        // Doubling copies and discards less than smaller steps would.
        bytes = Arrays.copyOf(bytes, (int) Math.max(needed, Math.min(limit, 2L * bytes.length)));
      }
    }

    /** Everything written so far. Nothing may be written afterwards. */
    byte[] written() {
      return size == bytes.length
          ? bytes
          : Arrays.copyOf(bytes, size);
    }

    /** Room for {@code count} zero bytes; returns where they begin. */
    int zeros(final long count) {
      reserve(count);
      final int at = size;
      size += (int) count;
      return at;
    }

    void fixed32(final int value) {
      final int at = zeros(Integer.BYTES); // may replace the array
      BIG_ENDIAN_INT.set(bytes, at, value);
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
      HeapBits.pack(bytes, at, values, 0, count, 0L, width);
    }

    /** A number lane: base, width, divisor and quotients. Overwrites {@code values}. */
    // Sonar S2178: the eager OR is deliberate: one branch for both tests, in a loop over every value.
    @SuppressWarnings("java:S2178")
    void numbers(final long[] values, final int count, final int leastWidth) {
      long base = Long.MAX_VALUE;
      for (int i = 0; i < count; i++) {
        base = Math.min(base, values[i]);
      }
      long used = 0; // every bit that some value has
      long divisor = 0;
      // With d = 2^shift * odd and inverse * odd = 1 modulo 2^64, rotateRight(n * inverse, shift) is n /
      // d
      // if d divides n and above limit = (2^64 - 1) / d otherwise. That takes the place of a division per
      // value. Only a new divisor needs divisions, and there are at most 64 of them in a lane.
      int shift = 0;
      long inverse = 0;
      long divisibleLimit = 0;
      for (int i = 0; i < count; i++) {
        final long distance = values[i] - base;
        values[i] = distance;
        used |= distance;
        if (divisor != 1
            && Long.compareUnsigned(Long.rotateRight(distance * inverse, shift), divisibleLimit) > 0 | divisor == 0) {
          divisor = commonDivisor(distance, divisor);
          if (divisor != 0) {
            shift = Long.numberOfTrailingZeros(divisor);
            inverse = inverse(divisor >>> shift);
            divisibleLimit = Long.divideUnsigned(-1L, divisor);
          }
        }
      }
      if (divisor != 0 && divisor != 1) {
        used = 0;
        for (int i = 0; i < count; i++) {
          final long quotient = Long.rotateRight(values[i] * inverse, shift);
          values[i] = quotient;
          used |= quotient;
        }
      }
      final int width = Math.max(leastWidth, bits(used));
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

    /** The number whose product with {@code odd} is 1 modulo 2^64. */
    private static long inverse(final long odd) {
      long inverse = odd * 3 ^ 2; // right in the low five bits; each step doubles them
      inverse *= 2 - odd * inverse;
      inverse *= 2 - odd * inverse;
      inverse *= 2 - odd * inverse;
      return inverse * (2 - odd * inverse);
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
