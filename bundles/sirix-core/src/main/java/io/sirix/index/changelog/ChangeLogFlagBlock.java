package io.sirix.index.changelog;

import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.HeapBits;
import io.sirix.page.pax.VarInt;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Objects;

/**
 * The flags of the exceptional records of one range of record keys (FMT-238).
 *
 * <p>
 * {@link Index} answers a lookup from the stored bytes in place. The block itself is the writer's
 * view: it holds the records of one block while a maintenance changes them. It keeps flag rows as
 * they are stored and reads the ones outside part 0 only when a change needs them.
 *
 * <p>
 * An expanded flag row, as {@link #decodeRow} returns it, has one byte per column behind a kind
 * byte, {@link #OBJECT} or {@link #NOT_AN_OBJECT}, and never the presence flag. A packed row is the
 * stored form.
 */
final class ChangeLogFlagBlock {
  static final int SHIFT = 10;
  /** Record keys per block. */
  static final int RECORDS = 1 << SHIFT;
  static final byte OBJECT = 1;
  static final byte NOT_AN_OBJECT = 2;
  /** The row number of a record the block does not hold. */
  static final int ABSENT = -1;
  /** For a block whose rows lie in part 0. */
  static final Parts NO_PARTS = (number, length) -> null;
  /** Values packed at a time. A multiple of eight, so that every run but the last ends at a byte. */
  static final int LANE = 64;

  private static final int SLOT = ChangeLogStorage.CHUNK_BYTES;
  /** Rows outside part 0 share a part up to this size, which bounds what one changed row rewrites. */
  private static final int SHARED_PART = 256;
  private static final int FLAG_BITS = 3;
  private static final int MAX_WIDTH = SHIFT;
  private static final int FLAGS =
      ChangeLogSlab.UNREPRESENTABLE | ChangeLogSlab.NON_INTEGRAL | ChangeLogSlab.NON_DOUBLE;

  /** Slots of a stored block by part number. */
  @FunctionalInterface
  interface Parts {
    /** A part that must have {@code length} bytes; null or bytes of another length if it does not. */
    byte @Nullable [] part(int number, int length);
  }

  /** The fields of a stored part 0. Reused from lookup to lookup; nothing here allocates. */
  static final class Index {
    private int rowBytes; // of the log it was reset for
    private int records;
    private int rows;
    private int base;
    private int stride;
    private int width;
    private int numberWidth;
    private int residualsAt;
    private int numbersAt;
    private int rowsAt;
    /** Whether the rows lie in part 0, at {@link #rowsAt}, and not in parts of their own. */
    private boolean rowsInside;

    void reset(final int columns) {
      rowBytes = rowBytes(columns);
    }

    /**
     * The number of the flag row of the record at {@code offset}, or {@link #ABSENT}. Part 0 has
     * {@code size} bytes at {@code from}. The row is at {@link #rowAt} in the same segment if
     * {@link #rowsInside}, else in the part {@link ChangeLogFlagBlock#partOfRow} names.
     */
    int locate(final MemorySegment slots, final int from, final int size, final int offset) {
      parse(slots, from, size);
      int low = 0;
      int high = records - 1;
      if (stride != 0) {
        // offset = base + i * stride + residual with 0 <= residual < 2^width leaves few i to look at.
        final int distance = offset - base;
        if (distance < 0) {
          return ABSENT;
        }
        high = Math.min(high, distance / stride);
        low = Math.max(0, (distance - (1 << width) + stride) / stride);
      }
      while (low <= high) {
        final int middle = (low + high) >>> 1;
        final int found = offset(slots, middle);
        if (found < offset) {
          low = middle + 1;
        } else if (found > offset) {
          high = middle - 1;
        } else {
          return row(slots, middle);
        }
      }
      return ABSENT;
    }

    boolean rowsInside() {
      return rowsInside;
    }

    /** Flag rows of the block. */
    int rows() {
      return rows;
    }

    /** Where row {@code number} begins in the segment that holds part 0. */
    int rowAt(final int number) {
      return rowsAt + number * rowBytes;
    }

    private void parse(final MemorySegment part0, final int from, final int size) {
      final int end = from + size;
      int at = from;
      try {
        final long storedRecords = VarInt.readUnsigned(part0, at);
        records = within(storedRecords, 1, RECORDS);
        at += VarInt.sizeOfUnsigned(storedRecords);
        final long storedRows = VarInt.readUnsigned(part0, at);
        rows = within(storedRows, 1, records);
        at += VarInt.sizeOfUnsigned(storedRows);
        final long storedBase = VarInt.readSigned(part0, at);
        base = within(storedBase, 1 - RECORDS, RECORDS - 1);
        at += VarInt.sizeOfSigned(storedBase);
        final long storedStride = VarInt.readUnsigned(part0, at);
        stride = within(storedStride, 0, RECORDS - 1);
        at += VarInt.sizeOfUnsigned(storedStride);
      } catch (final IllegalArgumentException malformed) {
        throw new IllegalStateException("Malformed change-log flag block", malformed);
      }
      // Whatever follows the part in the segment was no part of these fields.
      if (at >= end) {
        throw damaged();
      }
      width = within(part0.get(ValueLayout.JAVA_BYTE, at++), 0, MAX_WIDTH);
      numberWidth = numberWidth(rows);
      residualsAt = at;
      numbersAt = at + HeapBits.packedBytes(records, width);
      rowsAt = numbersAt + HeapBits.packedBytes(records, numberWidth);
      final long whole = rowsAt - from + (long) rows * rowBytes;
      rowsInside = whole <= SLOT;
      if (size != (rowsInside
          ? whole
          : rowsAt - from)) {
        throw damaged();
      }
    }

    private static int within(final long value, final int least, final int most) {
      if (value < least || value > most) {
        throw damaged();
      }
      return (int) value;
    }

    private int offset(final MemorySegment part0, final int recordIndex) {
      final int offset = base + recordIndex * stride
          + (int) BitUnpackSimd.decodeAt(part0, residualsAt, width, BitUnpackSimd.maskFor(width), recordIndex);
      if (offset < 0 || offset >= RECORDS) {
        throw damaged();
      }
      return offset;
    }

    private int row(final MemorySegment part0, final int recordIndex) {
      final int row =
          (int) BitUnpackSimd.decodeAt(part0, numbersAt, numberWidth, BitUnpackSimd.maskFor(numberWidth), recordIndex);
      if (row >= rows) {
        throw damaged();
      }
      return row;
    }
  }

  private int columns;
  private int rowBytes;
  private int rowsPerPart;
  private int rowParts;
  private final Index stored = new Index();
  // Offsets, row numbers and counts are at most 1,024.
  private final short[] offsets = new short[RECORDS];
  private final short[] rowOf = new short[RECORDS];
  private final short[] uses = new short[RECORDS];
  /** The packed rows this block was given or has moved; null for a row that is as it was stored. */
  private final byte @Nullable [][] own = new byte[RECORDS][];
  private final int[] hashes = new int[RECORDS];
  private int rows;
  private int records;
  /** Part 0 in {@link #indexLength} bytes, 0 after a change. {@link #rowsInside} belongs to it. */
  private final byte[] index = new byte[SLOT];
  private int indexLength;
  private boolean rowsInside;
  private final long[] lane = new long[LANE];

  private final byte[] storedIndex = new byte[SLOT];
  private int storedLength;
  private int storedRecords;
  /** Stored rows outside part 0 that were read, by {@code number / rowsPerPart}. */
  private final byte @Nullable [][] groups = new byte[RECORDS][];
  private @Nullable Parts parts;

  ChangeLogFlagBlock(final int columns) {
    reset(columns);
  }

  /** Make this block, which must be {@link #clear}, the one of a log with {@code columns} columns. */
  void reset(final int columns) {
    if (columns < 1 || columns > 65_535) {
      throw new IllegalArgumentException("Invalid change-log column count");
    }
    this.columns = columns;
    rowBytes = rowBytes(columns);
    rowsPerPart = rowsPerPart(columns);
    rowParts = rowParts(columns);
    stored.reset(columns);
  }

  /** Bytes of one stored flag row: three bits per column and three for the kind. */
  static int rowBytes(final int columns) {
    return HeapBits.packedBytes(columns + 1, FLAG_BITS);
  }

  /** Whether the rows of the block that was loaded lie in part 0. */
  boolean storedRowsInside() {
    return stored.rowsInside;
  }

  /** Rows that share a part outside part 0. */
  static int rowsPerPart(final int columns) {
    return Math.max(1, SHARED_PART / rowBytes(columns));
  }

  /** Parts of one flag row that lies outside part 0. */
  static int rowParts(final int columns) {
    return (rowBytes(columns) + SLOT - 1) / SLOT;
  }

  /** The first part of row {@code number} of a block whose rows lie outside part 0. */
  static int partOfRow(final int number, final int columns) {
    return 1 + number / rowsPerPart(columns) * rowParts(columns);
  }

  /** Bytes of the rows that share the parts of row {@code number} in a block of {@code rows} rows. */
  static int groupBytes(final int number, final int rows, final int columns) {
    final int rowsPerPart = rowsPerPart(columns);
    return Math.min(rowsPerPart, rows - number / rowsPerPart * rowsPerPart) * rowBytes(columns);
  }

  /** Where row {@code number} begins in the bytes {@link #readGroup} returns for it. */
  static int rowInGroup(final int number, final int columns) {
    return number % rowsPerPart(columns) * rowBytes(columns);
  }

  /**
   * The rows that share the parts of row {@code number} in a block of {@code rows} rows outside part
   * 0.
   */
  static byte[] readGroup(final Parts parts, final int number, final int rows, final int columns) {
    final int length = groupBytes(number, rows, columns);
    final int first = partOfRow(number, columns);
    if (length <= SLOT) {
      return part(parts, first, length);
    }
    final byte[] row = new byte[length];
    for (int from = 0, part = first; from < length; from += SLOT, part++) {
      final int expected = Math.min(SLOT, length - from);
      System.arraycopy(part(parts, part, expected), 0, row, from, expected);
    }
    return row;
  }

  private static byte[] part(final Parts parts, final int number, final int length) {
    final byte[] bytes = parts.part(number, length);
    if (bytes == null || bytes.length != length) {
      throw damaged();
    }
    return bytes;
  }

  /** Expand the flag row stored at {@code from}. */
  static byte[] decodeRow(final byte[] packed, final int from, final int columns) {
    final byte[] row = new byte[columns + 1];
    HeapBits.unpackBytes(packed, from, FLAG_BITS, row, 0, columns + 1);
    final byte kind = row[columns];
    if (kind > 1) {
      throw damaged();
    }
    System.arraycopy(row, 0, row, 1, columns);
    for (int column = 1; column <= columns; column++) {
      row[column] <<= 1;
    }
    row[0] = kind == 0
        ? OBJECT
        : NOT_AN_OBJECT;
    return row;
  }

  /**
   * Store a row with these cell flags, presence ignored, in {@code packed}. {@code lane} holds
   * {@link #LANE} values.
   */
  static void packRow(final boolean object, final byte[] flags, final long[] lane, final byte[] packed) {
    final int columns = flags.length;
    int at = 0;
    for (int column = 0; column <= columns; column += LANE, at += LANE * FLAG_BITS / Byte.SIZE) {
      final int count = Math.min(LANE, columns + 1 - column);
      final int cells = Math.min(count, columns - column);
      for (int i = 0; i < cells; i++) {
        lane[i] = (flags[column + i] & FLAGS) >> 1;
      }
      if (cells != count) {
        lane[cells] = object
            ? 0
            : 1;
      }
      HeapBits.pack(packed, at, lane, 0, count, 0L, FLAG_BITS);
    }
  }

  /** Forget everything, as for a block that is not stored. */
  void clear() {
    records = 0;
    Arrays.fill(own, 0, rows, null);
    rows = 0;
    indexLength = 0;
    if (parts != null && !stored.rowsInside) {
      Arrays.fill(groups, 0, groups(stored.rows), null);
    }
    storedLength = 0;
    storedRecords = 0;
    parts = null;
  }

  /**
   * Read part 0 of a stored block. {@link #loadRows} completes the block; between the two calls the
   * caller can check that the bytes it handed over were stable.
   */
  void loadIndex(final MemorySegment part0) {
    clear();
    final int length = Math.toIntExact(part0.byteSize());
    if (length > SLOT) {
      throw damaged();
    }
    stored.parse(part0, 0, length);
    final byte[] bytes = storedIndex;
    MemorySegment.copy(part0, ValueLayout.JAVA_BYTE, 0, bytes, 0, length);
    int previous = -1;
    for (int from = 0; from < stored.records; from += LANE) {
      final int count = Math.min(LANE, stored.records - from);
      HeapBits.unpack(bytes, stored.residualsAt + from / Byte.SIZE * stored.width, stored.width, lane, 0, count);
      for (int i = 0; i < count; i++) {
        final int offset = stored.base + (from + i) * stored.stride + (int) lane[i];
        if (offset <= previous || offset >= RECORDS) {
          throw damaged();
        }
        offsets[from + i] = (short) offset;
        previous = offset;
      }
      HeapBits.unpack(bytes, stored.numbersAt + from / Byte.SIZE * stored.numberWidth, stored.numberWidth, lane, 0,
          count);
      for (int i = 0; i < count; i++) {
        final int number = (int) lane[i];
        if (number >= stored.rows) {
          throw damaged();
        }
        rowOf[from + i] = (short) number;
      }
    }
    storedLength = length;
  }

  /**
   * Check the block whose index was loaded. Rows outside part 0 are read from {@code parts} later.
   */
  void loadRows(final Parts parts) {
    final byte[] part0 = storedIndex;
    if (storedLength == 0) {
      throw new IllegalStateException("No change-log flag block was loaded");
    }
    requireZeroTail(part0, stored.residualsAt, (long) stored.records * stored.width);
    requireZeroTail(part0, stored.numbersAt, (long) stored.records * stored.numberWidth);
    Arrays.fill(uses, 0, stored.rows, (short) 0);
    for (int recordIndex = 0; recordIndex < stored.records; recordIndex++) {
      uses[rowOf[recordIndex]]++;
    }
    for (int number = 0; number < stored.rows; number++) {
      if (uses[number] == 0 || (stored.rowsInside && !legal(part0, stored.rowAt(number)))) {
        throw damaged();
      }
    }
    this.parts = parts;
    records = stored.records;
    storedRecords = records;
    rows = stored.rows;
    System.arraycopy(part0, 0, index, 0, storedLength);
    indexLength = storedLength;
    rowsInside = stored.rowsInside;
  }

  /**
   * Whether the packed row at {@code from} belongs to an exceptional record and has no unused bit
   * set.
   */
  private boolean legal(final byte[] packed, final int from) {
    int any = 0;
    for (int at = from; at < from + rowBytes; at++) {
      any |= packed[at];
    }
    // The kind is the last value: one bit, above it two of its own and the unused ones.
    final long kindAt = (long) columns * FLAG_BITS;
    final int first = from + (int) (kindAt >>> 3);
    final int last = from + rowBytes - 1;
    return any != 0 && (packed[first] & 0xff) >>> (kindAt & 7) <= 1 && (first == last || packed[last] == 0);
  }

  int records() {
    return records;
  }

  private int find(final int offset) {
    return Arrays.binarySearch(offsets, 0, records, (short) offset);
  }

  /**
   * Set the packed flags of the record at {@code offset}, or remove it with null. Keeps a new
   * {@code row}.
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  void set(final int offset, final byte @Nullable [] row) {
    if (offset < 0 || offset >= RECORDS) {
      throw new IllegalArgumentException("Record offset " + offset + " outside a change-log flag block");
    }
    final int found = find(offset);
    if (row == null) {
      if (found >= 0) {
        remove(found);
      }
      return;
    }
    if (row.length != rowBytes || !legal(row, 0)) {
      throw new IllegalArgumentException("Not the flags of an exceptional change-log record");
    }
    final int old = found < 0
        ? ABSENT
        : rowOf[found];
    if (old != ABSENT && same(old, row)) {
      return;
    }
    final int hash = Arrays.hashCode(row);
    int number = number(row, hash);
    if (number < 0 && old != ABSENT && uses[old] == 1) {
      // The new row takes the number of the old one, so that part 0 stays unless it holds the rows.
      give(old, row, hash);
      if (rowsInside) {
        indexLength = 0;
      }
      return;
    }
    indexLength = 0;
    if (number < 0) {
      number = rows++;
      uses[number] = 0;
      give(number, row, hash);
    }
    uses[number]++;
    if (old != ABSENT) {
      rowOf[found] = (short) number;
      release(old);
    } else {
      insert(-found - 1, offset, number);
    }
  }

  private void insert(final int at, final int offset, final int number) {
    System.arraycopy(offsets, at, offsets, at + 1, records - at);
    System.arraycopy(rowOf, at, rowOf, at + 1, records - at);
    offsets[at] = (short) offset;
    rowOf[at] = (short) number;
    records++;
  }

  private void remove(final int recordIndex) {
    final int old = rowOf[recordIndex];
    System.arraycopy(offsets, recordIndex + 1, offsets, recordIndex, records - recordIndex - 1);
    System.arraycopy(rowOf, recordIndex + 1, rowOf, recordIndex, records - recordIndex - 1);
    records--;
    indexLength = 0;
    release(old);
  }

  /** Give up one use of a row. The last row takes the number of a row that nothing uses any more. */
  private void release(final int number) {
    if (--uses[number] != 0) {
      return;
    }
    final int last = rows - 1;
    if (number != last) {
      final byte[] source = source(last);
      final int from = from(last);
      final byte[] moved = Arrays.copyOfRange(source, from, from + rowBytes);
      give(number, moved, Arrays.hashCode(moved));
      uses[number] = uses[last];
      for (int recordIndex = 0; recordIndex < records; recordIndex++) {
        if (rowOf[recordIndex] == last) {
          rowOf[recordIndex] = (short) number;
        }
      }
    }
    own[last] = null;
    rows = last;
  }

  private void give(final int number, final byte[] row, final int hash) {
    hashes[number] = hash;
    own[number] = row;
  }

  /** The number of a row equal to {@code row} among those in memory, or a negative number. */
  private int number(final byte[] row, final int hash) {
    for (int number = 0; number < rows; number++) {
      final byte[] candidate = own[number];
      if (candidate != null
          ? hashes[number] == hash && Arrays.equals(candidate, row)
          : inMemory(number) && same(number, row)) {
        return number;
      }
    }
    return ABSENT;
  }

  /** Whether an unchanged stored row lies in part 0 or in a part that was read. */
  private boolean inMemory(final int number) {
    return stored.rowsInside || groups[number / rowsPerPart] != null;
  }

  private boolean same(final int number, final byte[] row) {
    final byte[] source = source(number);
    final int from = from(number);
    return Arrays.equals(source, from, from + rowBytes, row, 0, rowBytes);
  }

  /** The bytes that hold row {@code number}, at {@link #from}. Reads its parts if necessary. */
  private byte[] source(final int number) {
    final byte[] given = own[number];
    return given != null
        ? given
        : storedSource(number);
  }

  private int from(final int number) {
    return own[number] != null
        ? 0
        : storedFrom(number);
  }

  private byte[] storedSource(final int number) {
    if (stored.rowsInside) {
      return storedIndex;
    }
    final int group = number / rowsPerPart;
    byte[] read = groups[group];
    if (read == null) {
      read =
          readGroup(Objects.requireNonNull(parts, "No change-log flag block was loaded"), number, stored.rows, columns);
      for (int from = 0; from < read.length; from += rowBytes) {
        if (!legal(read, from)) {
          throw damaged();
        }
      }
      groups[group] = read;
    }
    return read;
  }

  private int storedFrom(final int number) {
    return stored.rowsInside
        ? stored.rowAt(number)
        : number % rowsPerPart * rowBytes;
  }

  private int parts(final int count) {
    return 1 + groups(count) * rowParts;
  }

  /** Groups of rows that share their parts among {@code count} rows outside part 0. */
  private int groups(final int count) {
    return (count + rowsPerPart - 1) / rowsPerPart;
  }

  /** Parts the block has now: none without records, one if the rows fit part 0. */
  int parts() {
    if (records == 0) {
      return 0;
    }
    index();
    return rowsInside
        ? 1
        : parts(rows);
  }

  /** Parts the block had when it was loaded. */
  int storedParts() {
    if (storedRecords == 0) {
      return 0;
    }
    return stored.rowsInside
        ? 1
        : parts(stored.rows);
  }

  /** Whether the bytes of one of the {@link #parts} differ from the ones that were loaded. */
  boolean changed(final int part) {
    if (part >= storedParts()) {
      return true;
    }
    if (part == 0) {
      return !Arrays.equals(index, 0, indexLength, storedIndex, 0, storedLength);
    }
    final int first = (part - 1) / rowParts * rowsPerPart;
    final int count = Math.min(rowsPerPart, rows - first);
    if (count != Math.min(rowsPerPart, stored.rows - first)) {
      return true;
    }
    final int slice = (part - 1) % rowParts * SLOT;
    final int length = Math.min(rowBytes - slice, SLOT);
    for (int number = first; number < first + count; number++) {
      final byte[] given = own[number];
      if (given != null) {
        final int from = storedFrom(number) + slice;
        if (!Arrays.equals(storedSource(number), from, from + length, given, slice, slice + length)) {
          return true;
        }
      }
    }
    return false;
  }

  /** Write one part to the beginning of {@code target}, which holds a slot; returns its length. */
  int part(final int number, final byte[] target) {
    if (number == 0) {
      index();
      System.arraycopy(index, 0, target, 0, indexLength);
      return indexLength;
    }
    final int first = (number - 1) / rowParts * rowsPerPart;
    final int slice = (number - 1) % rowParts * SLOT;
    final int length = Math.min(rowBytes - slice, SLOT);
    final int count = Math.min(rowsPerPart, rows - first);
    for (int row = 0; row < count; row++) {
      System.arraycopy(source(first + row), from(first + row) + slice, target, row * length, length);
    }
    return count * length;
  }

  /** Write part 0 to {@link #index} unless it is there. */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private void index() {
    if (indexLength != 0) {
      return;
    }
    final int stride = records == 1
        ? 0
        : (offsets[records - 1] - offsets[0]) / (records - 1);
    int base = Integer.MAX_VALUE;
    int highest = Integer.MIN_VALUE;
    for (int recordIndex = 0, line = 0; recordIndex < records; recordIndex++, line += stride) {
      final int distance = offsets[recordIndex] - line;
      base = Math.min(base, distance);
      highest = Math.max(highest, distance);
    }
    final int width = Integer.SIZE - Integer.numberOfLeadingZeros(highest - base);
    final int numberWidth = numberWidth(rows);
    final int residualsAt = VarInt.sizeOfUnsigned(records) + VarInt.sizeOfUnsigned(rows) + VarInt.sizeOfSigned(base)
        + VarInt.sizeOfUnsigned(stride) + 1;
    final int numbersAt = residualsAt + HeapBits.packedBytes(records, width);
    final int rowsAt = numbersAt + HeapBits.packedBytes(records, numberWidth);
    final long whole = rowsAt + (long) rows * rowBytes;
    rowsInside = whole <= SLOT;
    final byte[] bytes = index;
    int at = VarInt.writeUnsigned(bytes, 0, records);
    at = VarInt.writeUnsigned(bytes, at, rows);
    at = VarInt.writeSigned(bytes, at, base);
    at = VarInt.writeUnsigned(bytes, at, stride);
    bytes[at] = (byte) width;
    for (int from = 0; from < records; from += LANE) {
      final int count = Math.min(LANE, records - from);
      for (int i = 0; i < count; i++) {
        lane[i] = offsets[from + i] - (from + i) * stride - base;
      }
      HeapBits.pack(bytes, residualsAt + from / Byte.SIZE * width, lane, 0, count, 0L, width);
      for (int i = 0; i < count; i++) {
        lane[i] = rowOf[from + i];
      }
      HeapBits.pack(bytes, numbersAt + from / Byte.SIZE * numberWidth, lane, 0, count, 0L, numberWidth);
    }
    if (rowsInside) {
      for (int number = 0; number < rows; number++) {
        System.arraycopy(source(number), from(number), bytes, rowsAt + number * rowBytes, rowBytes);
      }
    }
    indexLength = rowsInside
        ? (int) whole
        : rowsAt;
  }

  private static int numberWidth(final int rows) {
    return Integer.SIZE - Integer.numberOfLeadingZeros(rows - 1);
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
