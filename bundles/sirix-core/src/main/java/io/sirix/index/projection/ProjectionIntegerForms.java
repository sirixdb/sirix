/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexRowGroupCodec.BitWriter;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.concurrent.atomic.LongAdder;

/**
 * The two forms of a projection body's integer lane beside plain frame-of-reference packing
 * (FMT-240): a common divisor and a sorted dictionary.
 *
 * <pre>
 *   divisor:     i64 base; u8 66; i64 divisor; u8 width; packed quotients
 *   dictionary:  i64 base; u8 67; u8 count - 1; i64 entry[1 .. count - 1]; packed positions
 * </pre>
 *
 * <p>
 * Both keep the order of the cells in their codes, so a filter compares codes. Their limits keep a
 * code narrow enough for {@link ProjectionIndexRowGroupCodec#unpackScaledInto} and
 * {@link ProjectionIndexRowGroupCodec#unpackMappedInto}, which take several codes from one load and
 * so spend no more instructions on a value than the plain form does. That is also why a lane of 64
 * bits stays plain: it is read without unpacking.
 */
final class ProjectionIntegerForms {

  static final int SELECTOR_DIVISOR = 66;
  static final int SELECTOR_DICTIONARY = 67;

  /** Base and selector, common to every form. */
  static final int HEAD_BYTES = Long.BYTES + 1;
  /** Bytes of the divisor form between the head and the codes. */
  static final int DIVISOR_BYTES = Long.BYTES + 1;
  /** Fewer rows would not pay for reading what the form puts in front of its codes. */
  static final int MIN_ROWS = 64;
  /** An entry costs a read as much as several codes, so each has to stand for a few rows. */
  static final int ROWS_PER_ENTRY = 4;
  static final int MAX_ENTRIES = 1 << ProjectionIndexRowGroupCodec.MAX_GROUPED_WIDTH;

  /** A hash of this many bits starts the search for a cell: twice as many places as entries. */
  private static final int HASH_BITS = ProjectionIndexRowGroupCodec.MAX_GROUPED_WIDTH + 1;
  /**
   * A search goes upwards and does not wrap: behind the last place it can start at there is room for
   * every entry to be in its way.
   */
  private static final int SLOTS = (1 << HASH_BITS) + MAX_ENTRIES;

  /** Counted only where {@link ProjectionColumnStore#segmentDiagEnabled()}. */
  private static final LongAdder SLOTS_PROBED = new LongAdder();
  private static final LongAdder ENTRIES_READ = new LongAdder();

  /** No code of a lane is as large: a literal beyond every cell translates to it. */
  private static final long BEYOND_EVERY_CODE = 1L << ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH;

  private static final class Scratch {
    /** Entries of the dictionary being written or read. */
    final long[] entries = new long[MAX_ENTRIES];
    final long[] slotCells = new long[SLOTS];
    /** Position in {@link #entries} plus one; zero marks a free slot. */
    final short[] slotEntries = new short[SLOTS];
    /** For each row the position in {@link #entries} its cell had when it was met. */
    final byte[] rowEntries = new byte[ProjectionIndexRowGroupPage.MAX_ROWS];
    /** For each of those positions the one in the sorted dictionary. */
    final short[] codes = new short[MAX_ENTRIES];
  }

  // Sonar S5164: scratch space of a thread, kept for the life of the thread so that no read or commit
  // allocates it again.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<Scratch> SCRATCH = ThreadLocal.withInitial(Scratch::new);

  private ProjectionIntegerForms() {}

  // ==================== writing ====================

  /**
   * Append the integer lane of {@code values[0 .. rowCount)} to a segment whose bytes so far are in
   * {@code out}: the shorter new form where it saves a tenth of the segment, else the plain form. The
   * choice depends on the cells alone, so equal cells give equal bytes.
   */
  static void encode(final ByteArrayOutputStream out, final long[] values, final int rowCount) {
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = 0; i < rowCount; i++) {
      min = Math.min(min, values[i]);
      max = Math.max(max, values[i]);
    }
    final int plainWidth = ProjectionIndexRowGroupCodec.rangeWidth(min, max);
    if (rowCount < MIN_ROWS || plainWidth == 0 || plainWidth == Long.SIZE) {
      ProjectionIndexRowGroupCodec.encodeForBitPacked(out, values, rowCount, min, plainWidth);
      return;
    }
    final int segmentHead = out.size() + HEAD_BYTES;
    final int mostBytes = 9 * (segmentHead + runBytes(rowCount, plainWidth)) / 10;

    final int widestCode = Math.min(ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH,
        8 * (mostBytes - segmentHead - DIVISOR_BYTES) / rowCount);
    final long divisor = widestCode > 0
        ? commonDivisor(values, rowCount, min, (max - min >>> widestCode) + 1)
        : 0;
    final int divisorWidth = divisor == 0
        ? 0
        : ProjectionIndexRowGroupCodec.widthOf((max - min) / divisor);

    final Scratch scratch = SCRATCH.get();
    final int entries = collectEntries(scratch, values, rowCount, mostEntries(rowCount, segmentHead, divisor == 0
        ? mostBytes
        : segmentHead + DIVISOR_BYTES + runBytes(rowCount, divisorWidth) - 1));
    if (entries > 0) {
      writeDictionary(out, scratch, rowCount, entries);
    } else if (divisor != 0) {
      writeDivisor(out, values, rowCount, min, divisor, divisorWidth);
    } else {
      ProjectionIndexRowGroupCodec.encodeForBitPacked(out, values, rowCount, min, plainWidth);
    }
  }

  static int runBytes(final int rowCount, final int width) {
    return (rowCount * width + 7) >>> 3;
  }

  /**
   * Greatest common divisor of the distances to {@code min}, which are below 2^56 and not all 0, or 0
   * as soon as it is below {@code least}. Whether the divisor so far divides a distance is seen by a
   * multiplication, see {@link #inverseOf}: exactly the multiples of a divisor stay small.
   */
  private static long commonDivisor(final long[] values, final int rowCount, final long min, final long least) {
    long divisor = 0;
    // Until there is a divisor only the distance 0 passes the test.
    long inverse = 1;
    int twos = 0;
    long largestQuotient = 0;
    for (int i = 0; i < rowCount; i++) {
      final long distance = values[i] - min;
      if (Long.compareUnsigned(Long.rotateRight(distance * inverse, twos), largestQuotient) <= 0) {
        continue;
      }
      divisor = greatestCommonDivisor(divisor, distance);
      if (divisor < least) {
        return 0;
      }
      twos = Long.numberOfTrailingZeros(divisor);
      inverse = inverseOf(divisor >>> twos);
      largestQuotient = Long.divideUnsigned(-1L, divisor);
    }
    return divisor;
  }

  private static long greatestCommonDivisor(final long first, final long second) {
    long divisor = first;
    long rest = second;
    while (rest != 0) {
      final long next = divisor % rest;
      divisor = rest;
      rest = next;
    }
    return divisor;
  }

  /**
   * The number that {@code odd} times is 1 modulo 2^64. A multiple of {@code odd} times this number
   * is the quotient, which saves the division. Each step doubles the correct bits, of which an odd
   * number itself has three.
   */
  private static long inverseOf(final long odd) {
    long inverse = odd;
    for (int bits = 3; bits < Long.SIZE; bits *= 2) {
      inverse *= 2 - odd * inverse;
    }
    return inverse;
  }

  /**
   * How many entries a dictionary can have in a segment of {@code mostBytes}, or 0 if they are fewer
   * than three: the distance of two values is their divisor, and that form is as short.
   */
  private static int mostEntries(final int rowCount, final int segmentHead, final int mostBytes) {
    int most = 0;
    for (int width = 2; width <= ProjectionIndexRowGroupCodec.MAX_GROUPED_WIDTH; width++) {
      final int room = mostBytes - segmentHead - 1 - runBytes(rowCount, width);
      if (room < 2 * Long.BYTES) {
        // No third entry fits behind the base, and a wider code leaves still less room.
        break;
      }
      most = Math.max(most, Math.min(1 << width, room / Long.BYTES + 1));
    }
    return Math.min(most, rowCount / ROWS_PER_ENTRY);
  }

  /**
   * Collect the distinct cells in {@code scratch}, in the order they are met, and for each row which
   * of them it holds.
   *
   * @return how many there are, or 0 as soon as they are more than {@code mostEntries}
   */
  private static int collectEntries(final Scratch scratch, final long[] values, final int rowCount,
      final int mostEntries) {
    if (mostEntries == 0) {
      return 0;
    }
    Arrays.fill(scratch.slotEntries, (short) 0);
    int entries = 0;
    for (int i = 0; i < rowCount; i++) {
      final long cell = values[i];
      final int slot = slotOf(scratch, cell);
      int entry = scratch.slotEntries[slot];
      if (entry == 0) {
        if (entries == mostEntries) {
          return 0;
        }
        scratch.slotCells[slot] = cell;
        scratch.entries[entries++] = cell;
        entry = entries;
        scratch.slotEntries[slot] = (short) entry;
      }
      scratch.rowEntries[i] = (byte) (entry - 1);
    }
    return entries;
  }

  /** The slot that holds {@code cell}, or the free one it belongs in. */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private static int slotOf(final Scratch scratch, final long cell) {
    final int start = (int) (cell * 0x9E3779B97F4A7C15L >>> Long.SIZE - HASH_BITS);
    int slot = start;
    while (scratch.slotEntries[slot] != 0 && scratch.slotCells[slot] != cell) {
      slot++;
    }
    if (ProjectionColumnStore.segmentDiagEnabled()) {
      SLOTS_PROBED.add(slot - start + 1);
    }
    return slot;
  }

  private static void writeDictionary(final ByteArrayOutputStream out, final Scratch scratch, final int rowCount,
      final int entries) {
    Arrays.sort(scratch.entries, 0, entries);
    ProjectionIndexRowGroupCodec.putLongLE(out, scratch.entries[0]);
    out.write(SELECTOR_DICTIONARY);
    out.write(entries - 1);
    for (int entry = 0; entry < entries; entry++) {
      scratch.codes[scratch.slotEntries[slotOf(scratch, scratch.entries[entry])] - 1] = (short) entry;
      if (entry > 0) {
        ProjectionIndexRowGroupCodec.putLongLE(out, scratch.entries[entry]);
      }
    }
    final int width = codeWidth(entries);
    final BitWriter codes = new BitWriter(out);
    for (int i = 0; i < rowCount; i++) {
      codes.write(scratch.codes[scratch.rowEntries[i] & 0xFF], width);
    }
    codes.flush();
  }

  private static void writeDivisor(final ByteArrayOutputStream out, final long[] values, final int rowCount,
      final long base, final long divisor, final int width) {
    ProjectionIndexRowGroupCodec.putLongLE(out, base);
    out.write(SELECTOR_DIVISOR);
    ProjectionIndexRowGroupCodec.putLongLE(out, divisor);
    out.write(width);
    final int twos = Long.numberOfTrailingZeros(divisor);
    final long inverse = inverseOf(divisor >>> twos);
    final BitWriter codes = new BitWriter(out);
    for (int i = 0; i < rowCount; i++) {
      codes.write((values[i] - base >>> twos) * inverse, width);
    }
    codes.flush();
  }

  // ==================== reading ====================

  /** Whether {@code selector} names one of the two forms of this class. */
  static boolean isForm(final int selector) {
    return selector == SELECTOR_DIVISOR || selector == SELECTOR_DICTIONARY;
  }

  /**
   * Decode the form {@code selector} names; {@code at} is the first byte behind the head. The
   * caller's cursor stays out of the signature: where this call is not inlined, it would cost an
   * object.
   *
   * @return the byte position behind the lane
   */
  static int decodeInto(final byte[] segment, final int at, final int selector, final long base, final int rowCount,
      final long[] out) {
    if (selector == SELECTOR_DIVISOR) {
      final long divisor = readDivisor(segment, at);
      final int width = requireDivisorForm(segment, at, rowCount, divisor);
      return ProjectionIndexRowGroupCodec.unpackScaledInto(segment, at + DIVISOR_BYTES, rowCount, width, base, divisor,
          out, 0);
    }
    final int count = requireDictionaryForm(segment, at, rowCount);
    final long[] table = SCRATCH.get().entries;
    loadTable(segment, at, count, base, table);
    return ProjectionIndexRowGroupCodec.unpackMappedInto(segment, codesOf(at, count), rowCount, codeWidth(count), table,
        out, 0);
  }

  /**
   * {@link #decodeInto(byte[], int, int, long, int, long[])} into a segment, eight bytes per row.
   */
  static int decodeInto(final byte[] segment, final int at, final int selector, final long base, final int rowCount,
      final MemorySegment out, final long outBase) {
    if (selector == SELECTOR_DIVISOR) {
      final long divisor = readDivisor(segment, at);
      final int width = requireDivisorForm(segment, at, rowCount, divisor);
      return ProjectionIndexRowGroupCodec.unpackScaledInto(segment, at + DIVISOR_BYTES, rowCount, width, base, divisor,
          out, outBase);
    }
    final int count = requireDictionaryForm(segment, at, rowCount);
    final long[] table = SCRATCH.get().entries;
    loadTable(segment, at, count, base, table);
    return ProjectionIndexRowGroupCodec.unpackMappedInto(segment, codesOf(at, count), rowCount, codeWidth(count), table,
        out, outBase);
  }

  /** The divisor of the form that starts at {@code at}, still to be checked. */
  static long readDivisor(final byte[] segment, final int at) {
    requireBytes(segment, at, DIVISOR_BYTES);
    return ProjectionIndexRowGroupCodec.getLongLE(segment, at);
  }

  /**
   * Check the divisor form whose {@link #readDivisor divisor} starts at {@code at}.
   *
   * @return the width of its codes
   */
  static int requireDivisorForm(final byte[] segment, final int at, final int rowCount, final long divisor) {
    final int width = segment[at + Long.BYTES] & 0xFF;
    if (divisor < 2 || width == 0 || width > ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH) {
      throw new IllegalStateException("Corrupt integer lane: divisor " + divisor + " with codes of " + width + " bits");
    }
    requireBytes(segment, at + DIVISOR_BYTES, runBytes(rowCount, width));
    return width;
  }

  /**
   * Check the size of the dictionary form whose count byte is at {@code at}. The order of its entries
   * is checked where they are read, by {@link #loadTable} and {@link #translate}.
   *
   * @return the number of its entries
   */
  static int requireDictionaryForm(final byte[] segment, final int at, final int rowCount) {
    requireBytes(segment, at, 1);
    final int count = (segment[at] & 0xFF) + 1;
    if (count == 1) {
      throw new IllegalStateException("Corrupt integer lane: a dictionary of one entry");
    }
    final int codes = codesOf(at, count);
    requireBytes(segment, codes, runBytes(rowCount, codeWidth(count)));
    return count;
  }

  /** Where the codes of a dictionary start whose count byte is at {@code at}. */
  static int codesOf(final int at, final int count) {
    return at + 1 + (count - 1) * Long.BYTES;
  }

  static int codeWidth(final int count) {
    return ProjectionIndexRowGroupCodec.widthOf(count - 1L);
  }

  static void requireBytes(final byte[] segment, final int at, final int bytes) {
    if (bytes > segment.length - at) {
      throw new IllegalStateException(
          "Corrupt integer lane: " + bytes + " bytes at " + at + " of a segment of " + segment.length);
    }
  }

  /**
   * Load the entries of a dictionary checked by {@link #requireDictionaryForm} into {@code table} and
   * repeat the last one for every code a damaged run could hold beyond it.
   */
  static void loadTable(final byte[] segment, final int at, final int count, final long base, final long[] table) {
    table[0] = base;
    long previous = base;
    for (int entry = 1, from = at + 1; entry < count; entry++, from += Long.BYTES) {
      previous = nextEntry(segment, from, previous);
      table[entry] = previous;
    }
    Arrays.fill(table, count, 1 << codeWidth(count), previous);
    if (ProjectionColumnStore.segmentDiagEnabled()) {
      ENTRIES_READ.add(count - 1L);
    }
  }

  /**
   * The least number of bytes the segment can have whose integer lane starts at {@code laneAt} and is
   * plain; its own length if the lane is. A divisor form does not tell its largest code, only that
   * the highest bit of the code width is set in it.
   */
  static int leastPlainLength(final byte[] segment, final int laneAt, final int rowCount) {
    final int at = laneAt + HEAD_BYTES;
    final long range = switch (segment[at - 1]) {
      case SELECTOR_DIVISOR -> readDivisor(segment, at) << segment[at + Long.BYTES] - 1;
      case SELECTOR_DICTIONARY -> {
        final int codes = codesOf(at, (segment[at] & 0xFF) + 1);
        yield ProjectionIndexRowGroupCodec.getLongLE(segment, codes - Long.BYTES)
            - ProjectionIndexRowGroupCodec.getLongLE(segment, laneAt);
      }
      default -> 0L;
    };
    return range == 0
        ? segment.length
        : at + runBytes(rowCount, ProjectionIndexRowGroupCodec.widthOf(range));
  }

  private static long nextEntry(final byte[] segment, final int from, final long previous) {
    final long entry = ProjectionIndexRowGroupCodec.getLongLE(segment, from);
    if (entry <= previous) {
      throw new IllegalStateException("Corrupt integer lane: dictionary entry " + entry + " follows " + previous);
    }
    return entry;
  }

  static long entriesRead() {
    return ENTRIES_READ.sum();
  }

  static long slotsProbed() {
    return SLOTS_PROBED.sum();
  }

  // ==================== literals in the domain of the codes ====================

  /** Which code stands for a literal: chosen by the comparison it is used in. */
  enum Bound {
    /** The largest code whose cell is at most the literal, or -1: for {@code >} and {@code <=}. */
    FLOOR,
    /**
     * The smallest code whose cell is at least the literal, or one beyond: {@code >=} and {@code <}.
     */
    CEILING,
    /** The code of the literal, or -1: for {@code =} and {@code !=}. */
    EXACT
  }

  /** The code that {@code literal} is compared as in the divisor form. */
  static long translate(final long literal, final Bound bound, final long base, final long divisor) {
    if (literal < base) {
      return bound == Bound.CEILING
          ? 0
          : -1;
    }
    final long distance = literal - base;
    final long quotient = Long.divideUnsigned(distance, divisor);
    if (quotient >= BEYOND_EVERY_CODE) {
      return BEYOND_EVERY_CODE;
    }
    return bound == Bound.FLOOR || quotient * divisor == distance
        ? quotient
        : bound == Bound.CEILING
            ? quotient + 1
            : -1;
  }

  /**
   * The code that {@code literal} is compared as in the dictionary form whose count byte is at
   * {@code at}. It reads every entry, so it also refuses a dictionary out of order.
   */
  static long translate(final long literal, final Bound bound, final byte[] segment, final int at, final int count,
      final long base) {
    long previous = base;
    int below = base < literal
        ? 1
        : 0;
    boolean met = base == literal;
    for (int entry = 1, from = at + 1; entry < count; entry++, from += Long.BYTES) {
      previous = nextEntry(segment, from, previous);
      if (previous < literal) {
        below++;
      }
      met |= previous == literal;
    }
    if (ProjectionColumnStore.segmentDiagEnabled()) {
      ENTRIES_READ.add(count - 1L);
    }
    return codeAt(bound, below, met);
  }

  /**
   * {@link #translate(long, Bound, byte[], int, int, long)} for a second literal of the same row
   * group: the entries are known to ascend, so it looks at few of them.
   */
  static long search(final long literal, final Bound bound, final byte[] segment, final int at, final int count,
      final long base) {
    int below = 0;
    int end = count;
    boolean met = false;
    while (below < end) {
      final int middle = below + end >>> 1;
      final long entry = middle == 0
          ? base
          : entryAt(segment, at, middle);
      if (entry < literal) {
        below = middle + 1;
      } else {
        end = middle;
        met = entry == literal;
      }
    }
    return codeAt(bound, below, met);
  }

  private static long entryAt(final byte[] segment, final int at, final int entry) {
    if (ProjectionColumnStore.segmentDiagEnabled()) {
      ENTRIES_READ.increment();
    }
    return ProjectionIndexRowGroupCodec.getLongLE(segment, at + 1 + (entry - 1 << 3));
  }

  /**
   * The code of a literal that is above {@code below} entries and, if {@code met}, equal to the next
   * one.
   */
  private static long codeAt(final Bound bound, final int below, final boolean met) {
    return switch (bound) {
      case CEILING -> below;
      case FLOOR -> met
          ? below
          : below - 1L;
      case EXACT -> met
          ? below
          : -1;
    };
  }
}
