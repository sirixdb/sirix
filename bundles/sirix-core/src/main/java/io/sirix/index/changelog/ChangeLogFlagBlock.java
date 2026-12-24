package io.sirix.index.changelog;

import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.VarInt;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The flags of the exceptional records of one range of record keys (FMT-228).
 *
 * <p>
 * {@link Index} answers a lookup from the stored bytes in place. The block itself is the writer's
 * view: it holds the records of one block while a maintenance changes them.
 *
 * <p>
 * A flag row in memory has one byte per column behind a kind byte, {@link #OBJECT} or
 * {@link #NOT_AN_OBJECT}, and never the presence flag.
 */
final class ChangeLogFlagBlock {
  static final int SHIFT = 10;
  /** Record keys per block. */
  static final int RECORDS = 1 << SHIFT;
  static final byte OBJECT = 1;
  static final byte NOT_AN_OBJECT = 2;
  /** The location of a record the block does not hold. */
  static final long ABSENT = -1;

  private static final int SLOT = ChangeLogStorage.CHUNK_BYTES;
  private static final int FLAG_BITS = 3;
  private static final int MAX_WIDTH = SHIFT;
  private static final int FLAGS =
      ChangeLogSlab.UNREPRESENTABLE | ChangeLogSlab.NON_INTEGRAL | ChangeLogSlab.NON_DOUBLE;

  /** Slots of a stored block by part number; null where there is none. */
  @FunctionalInterface
  interface Parts {
    byte @Nullable [] part(int number);
  }

  /** The fields of a stored part 0. Reused from lookup to lookup; nothing here allocates. */
  static final class Index {
    private final int rowBytes;
    private int records;
    private int rows;
    private int base;
    private int stride;
    private int width;
    private int numberWidth;
    private long residualsAt;
    private long numbersAt;
    /** Where the rows begin in part 0, or -1 if they lie in parts of their own. */
    private long rowsAt;

    Index(final int columns) {
      rowBytes = rowBytes(columns);
    }

    /**
     * Where the flags of the record at {@code offset} are: a byte offset in {@code part0},
     * {@link #ABSENT}, or a smaller number that {@link ChangeLogFlagBlock#firstPart} translates.
     */
    long locate(final MemorySegment part0, final int offset) {
      parse(part0);
      int low = 0;
      int high = records - 1;
      while (low <= high) {
        final int middle = (low + high) >>> 1;
        final int found = offset(part0, middle);
        if (found < offset) {
          low = middle + 1;
        } else if (found > offset) {
          high = middle - 1;
        } else {
          final int row = row(part0, middle);
          return rowsAt < 0
              ? -2L - row
              : rowsAt + (long) row * rowBytes;
        }
      }
      return ABSENT;
    }

    private void parse(final MemorySegment part0) {
      final long size = part0.byteSize();
      long at = 0;
      try {
        final long storedRecords = VarInt.readUnsigned(part0, at);
        at += VarInt.sizeOfUnsigned(storedRecords);
        final long storedRows = VarInt.readUnsigned(part0, at);
        at += VarInt.sizeOfUnsigned(storedRows);
        final long storedBase = VarInt.readSigned(part0, at);
        at += VarInt.sizeOfSigned(storedBase);
        final long storedStride = VarInt.readUnsigned(part0, at);
        at += VarInt.sizeOfUnsigned(storedStride);
        if (storedRecords < 1 || storedRecords > RECORDS || storedRows < 1 || storedRows > storedRecords
            || storedBase <= -RECORDS || storedBase >= RECORDS || storedStride < 0 || storedStride >= RECORDS
            || at >= size) {
          throw damaged();
        }
        records = (int) storedRecords;
        rows = (int) storedRows;
        base = (int) storedBase;
        stride = (int) storedStride;
      } catch (final IllegalArgumentException malformed) {
        throw new IllegalStateException("Malformed change-log flag block", malformed);
      }
      width = part0.get(ValueLayout.JAVA_BYTE, at++);
      if (width < 0 || width > MAX_WIDTH) {
        throw damaged();
      }
      numberWidth = numberWidth(rows);
      residualsAt = at;
      numbersAt = at + NumberRegion.packedBytes(records, width);
      final long end = numbersAt + NumberRegion.packedBytes(records, numberWidth);
      final long whole = end + (long) rows * rowBytes;
      rowsAt = whole <= SLOT
          ? end
          : -1;
      if (size != (rowsAt < 0
          ? end
          : whole)) {
        throw damaged();
      }
    }

    private int offset(final MemorySegment part0, final int record) {
      final int offset = base + record * stride
          + (int) BitUnpackSimd.decodeAt(part0, residualsAt, width, BitUnpackSimd.maskFor(width), record);
      if (offset < 0 || offset >= RECORDS) {
        throw damaged();
      }
      return offset;
    }

    private int row(final MemorySegment part0, final int record) {
      final int row =
          (int) BitUnpackSimd.decodeAt(part0, numbersAt, numberWidth, BitUnpackSimd.maskFor(numberWidth), record);
      if (row >= rows) {
        throw damaged();
      }
      return row;
    }
  }

  private final int columns;
  private final int rowBytes;
  private final int rowParts;
  private final Index stored;
  private int[] offsets = {};
  private int[] rowOf = {};
  private int[] uses = {};
  private final List<byte[]> rows = new ArrayList<>(2);
  private long[] lane = {};
  private int records;
  private byte @Nullable [] index;
  private boolean rowsInside;

  private final List<byte[]> storedRows = new ArrayList<>(2);
  private byte @Nullable [] storedIndex;
  private int storedParts;

  ChangeLogFlagBlock(final int columns) {
    if (columns < 1 || columns > 65_535) {
      throw new IllegalArgumentException("Invalid change-log column count");
    }
    this.columns = columns;
    rowBytes = rowBytes(columns);
    rowParts = rowParts(columns);
    stored = new Index(columns);
  }

  /** Bytes of one stored flag row: three bits per column and three for the kind. */
  static int rowBytes(final int columns) {
    return NumberRegion.packedBytes(columns + 1, FLAG_BITS);
  }

  /** Parts of one flag row that lies outside part 0. */
  static int rowParts(final int columns) {
    return (rowBytes(columns) + SLOT - 1) / SLOT;
  }

  /** The first part of the row at a {@code location} below {@link #ABSENT}. */
  static int firstPart(final long location, final int columns) {
    return 1 + (int) (-2 - location) * rowParts(columns);
  }

  /**
   * The flag row stored at {@code from}, using {@code lane} of at least one more than the columns.
   */
  static byte[] decodeRow(final byte[] packed, final int from, final int columns, final long[] lane) {
    BitUnpackSimd.unpack(packed, from, FLAG_BITS, lane, 0, columns + 1);
    if (lane[columns] > 1) {
      throw damaged();
    }
    final byte[] row = new byte[columns + 1];
    row[0] = lane[columns] == 0
        ? OBJECT
        : NOT_AN_OBJECT;
    for (int column = 0; column < columns; column++) {
      row[column + 1] = (byte) (lane[column] << 1);
    }
    return row;
  }

  /** Forget everything, as for a block that is not stored. */
  void clear() {
    records = 0;
    rows.clear();
    index = null;
    storedRows.clear();
    storedIndex = null;
    storedParts = 0;
  }

  /**
   * Read part 0 of a stored block. {@link #loadRows} completes the block; between the two calls the
   * caller can check that the bytes it handed over were stable.
   */
  void loadIndex(final MemorySegment part0) {
    clear();
    stored.parse(part0);
    reserveRecords(stored.records);
    int previous = -1;
    for (int record = 0; record < stored.records; record++) {
      offsets[record] = stored.offset(part0, record);
      rowOf[record] = stored.row(part0, record);
      if (offsets[record] <= previous) {
        throw damaged();
      }
      previous = offsets[record];
    }
    storedIndex = part0.toArray(ValueLayout.JAVA_BYTE);
  }

  /** Read the flag rows of the block whose index was loaded, from part 0 or from their own parts. */
  void loadRows(final Parts parts) {
    final byte[] part0 = storedIndex;
    if (part0 == null) {
      throw new IllegalStateException("No change-log flag block was loaded");
    }
    requireZeroTail(part0, (int) stored.residualsAt, (long) stored.records * stored.width);
    requireZeroTail(part0, (int) stored.numbersAt, (long) stored.records * stored.numberWidth);
    if (uses.length < stored.rows) {
      uses = new int[stored.rows + 1];
    }
    Arrays.fill(uses, 0, stored.rows, 0);
    for (int record = 0; record < stored.records; record++) {
      uses[rowOf[record]]++;
    }
    final boolean inside = stored.rowsAt >= 0;
    final byte[] packed = inside
        ? part0
        : new byte[rowBytes];
    final long[] scratch = reserveLane(columns + 1);
    for (int number = 0; number < stored.rows; number++) {
      int from = 0;
      if (inside) {
        from = (int) stored.rowsAt + number * rowBytes;
      } else {
        copyRow(parts, 1 + number * rowParts, packed);
      }
      requireZeroTail(packed, from, (columns + 1L) * FLAG_BITS);
      final byte[] row = decodeRow(packed, from, columns, scratch);
      if (uses[number] == 0 || !exceptional(row) || number(row) >= 0) {
        throw damaged();
      }
      rows.add(row);
    }
    records = stored.records;
    storedRows.addAll(rows);
    storedParts = inside
        ? 1
        : 1 + stored.rows * rowParts;
  }

  /** Assemble one row from the {@code parts} that begin at number {@code first}. */
  static void copyRow(final Parts parts, final int first, final byte[] packed) {
    for (int from = 0, part = first; from < packed.length; from += SLOT, part++) {
      final byte[] bytes = parts.part(part);
      final int expected = Math.min(SLOT, packed.length - from);
      if (bytes == null || bytes.length != expected) {
        throw damaged();
      }
      System.arraycopy(bytes, 0, packed, from, expected);
    }
  }

  int records() {
    return records;
  }

  /** The flag row of the record at {@code offset}, not to be modified, or null. */
  byte @Nullable [] row(final int offset) {
    final int record = Arrays.binarySearch(offsets, 0, records, offset);
    return record < 0
        ? null
        : rows.get(rowOf[record]);
  }

  /**
   * Set the flags of the record at {@code offset}, or remove it with null. Keeps a new {@code row}.
   */
  void set(final int offset, final byte @Nullable [] row) {
    if (offset < 0 || offset >= RECORDS) {
      throw new IllegalArgumentException("Record offset " + offset + " outside a change-log flag block");
    }
    final int found = Arrays.binarySearch(offsets, 0, records, offset);
    if (row == null) {
      if (found >= 0) {
        final int old = rowOf[found];
        System.arraycopy(offsets, found + 1, offsets, found, records - found - 1);
        System.arraycopy(rowOf, found + 1, rowOf, found, records - found - 1);
        records--;
        index = null;
        release(old);
      }
      return;
    }
    if (row.length != columns + 1 || (row[0] != OBJECT && row[0] != NOT_AN_OBJECT) || !exceptional(row)) {
      throw new IllegalArgumentException("Not the flags of an exceptional change-log record");
    }
    for (int column = 1; column <= columns; column++) {
      if ((row[column] & ~FLAGS) != 0) {
        throw new IllegalArgumentException("Unknown change-log cell flags");
      }
    }
    index = null;
    final int number = acquire(row);
    if (found >= 0) {
      final int old = rowOf[found];
      rowOf[found] = number;
      release(old);
    } else {
      final int insert = -found - 1;
      reserveRecords(records + 1);
      System.arraycopy(offsets, insert, offsets, insert + 1, records - insert);
      System.arraycopy(rowOf, insert, rowOf, insert + 1, records - insert);
      offsets[insert] = offset;
      rowOf[insert] = number;
      records++;
    }
  }

  /** Rows of a block are few and mostly shared arrays, so a search beats a map. */
  private int number(final byte[] row) {
    for (int number = 0, count = rows.size(); number < count; number++) {
      final byte[] candidate = rows.get(number);
      if (Arrays.equals(candidate, row)) {
        return number;
      }
    }
    return -1;
  }

  private int acquire(final byte[] row) {
    int number = number(row);
    if (number < 0) {
      number = rows.size();
      rows.add(row);
      if (number == uses.length) {
        uses = Arrays.copyOf(uses, 2 * number + 2);
      }
      uses[number] = 0;
    }
    uses[number]++;
    return number;
  }

  private void reserveRecords(final int count) {
    if (count > offsets.length) {
      final int capacity = Math.min(RECORDS, Math.max(count + 8, 2 * offsets.length));
      offsets = Arrays.copyOf(offsets, capacity);
      rowOf = Arrays.copyOf(rowOf, capacity);
    }
  }

  private long[] reserveLane(final int values) {
    if (values > lane.length) {
      lane = new long[values];
    }
    return lane;
  }

  /** Give up one use of a row. The last row takes the number of a row that nothing uses any more. */
  private void release(final int number) {
    if (--uses[number] != 0) {
      return;
    }
    final int last = rows.size() - 1;
    final byte[] moved = rows.remove(last);
    if (number != last) {
      rows.set(number, moved);
      uses[number] = uses[last];
      for (int record = 0; record < records; record++) {
        if (rowOf[record] == last) {
          rowOf[record] = number;
        }
      }
    }
  }

  /** Parts the block has now: none without records, one if the rows fit part 0. */
  int parts() {
    if (records == 0) {
      return 0;
    }
    index();
    return rowsInside
        ? 1
        : 1 + rows.size() * rowParts;
  }

  /** Parts the block had when it was loaded. */
  int storedParts() {
    return storedParts;
  }

  /** Whether the bytes of a part differ from the ones that were loaded. */
  boolean changed(final int part) {
    if (part >= storedParts) {
      return true;
    }
    if (part == 0) {
      return !Arrays.equals(index(), storedIndex);
    }
    final byte[] before = storedRows.get((part - 1) / rowParts);
    final byte[] now = rows.get((part - 1) / rowParts);
    return !Arrays.equals(before, now) && !Arrays.equals(rowPart(before, part), rowPart(now, part));
  }

  /** The bytes of one part. */
  byte[] part(final int number) {
    return number == 0
        ? index()
        : rowPart(rows.get((number - 1) / rowParts), number);
  }

  private byte[] rowPart(final byte[] row, final int part) {
    final byte[] packed = new byte[rowBytes];
    packRow(row, packed, 0);
    final int from = (part - 1) % rowParts * SLOT;
    return Arrays.copyOfRange(packed, from, Math.min(rowBytes, from + SLOT));
  }

  private void packRow(final byte[] row, final byte[] packed, final int at) {
    final long[] scratch = reserveLane(columns + 1);
    for (int column = 0; column < columns; column++) {
      scratch[column] = row[column + 1] >> 1;
    }
    scratch[columns] = row[0] == OBJECT
        ? 0
        : 1;
    BitUnpackSimd.pack(scratch, 0, columns + 1, FLAG_BITS, packed, at);
  }

  /** Part 0, written on first use after a change. */
  private byte[] index() {
    final byte[] present = index;
    if (present != null) {
      return present;
    }
    final int stride = records == 1
        ? 0
        : (offsets[records - 1] - offsets[0]) / (records - 1);
    int base = Integer.MAX_VALUE;
    for (int record = 0; record < records; record++) {
      base = Math.min(base, offsets[record] - record * stride);
    }
    reserveLane(Math.max(records, columns + 1));
    int residuals = 0;
    for (int record = 0; record < records; record++) {
      lane[record] = (long) offsets[record] - (long) record * stride - base;
      residuals |= (int) lane[record];
    }
    final int width = Integer.SIZE - Integer.numberOfLeadingZeros(residuals);
    final int numberWidth = numberWidth(rows.size());
    final int residualsAt = VarInt.sizeOfUnsigned(records) + VarInt.sizeOfUnsigned(rows.size())
        + VarInt.sizeOfSigned(base) + VarInt.sizeOfUnsigned(stride) + 1;
    final int numbersAt = residualsAt + NumberRegion.packedBytes(records, width);
    final int rowsAt = numbersAt + NumberRegion.packedBytes(records, numberWidth);
    final long whole = rowsAt + (long) rows.size() * rowBytes;
    rowsInside = whole <= SLOT;
    final byte[] bytes = new byte[rowsInside
        ? (int) whole
        : rowsAt];
    int at = VarInt.writeUnsigned(bytes, 0, records);
    at = VarInt.writeUnsigned(bytes, at, rows.size());
    at = VarInt.writeSigned(bytes, at, base);
    at = VarInt.writeUnsigned(bytes, at, stride);
    bytes[at] = (byte) width;
    BitUnpackSimd.pack(lane, 0, records, width, bytes, residualsAt);
    for (int record = 0; record < records; record++) {
      lane[record] = rowOf[record];
    }
    BitUnpackSimd.pack(lane, 0, records, numberWidth, bytes, numbersAt);
    if (rowsInside) {
      for (int number = 0; number < rows.size(); number++) {
        packRow(rows.get(number), bytes, rowsAt + number * rowBytes);
      }
    }
    index = bytes;
    return bytes;
  }

  private static int numberWidth(final int rows) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(rows - 1);
  }

  private static boolean exceptional(final byte[] row) {
    if (row[0] != OBJECT) {
      return true;
    }
    for (int column = 1; column < row.length; column++) {
      if (row[column] != 0) {
        return true;
      }
    }
    return false;
  }

  /** The bits behind a lane of {@code bits} bits, up to the next byte, must be zero. */
  private static void requireZeroTail(final byte[] bytes, final int at, final long bits) {
    final int used = (int) (bits & 7);
    if (used != 0 && (bytes[at + (int) (bits >>> 3)] & 0xff) >>> used != 0) {
      throw damaged();
    }
  }

  private static IllegalStateException damaged() {
    return new IllegalStateException("Invalid change-log flag block");
  }
}
