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
  /**
   * Widest code whose sum takes fewer instructions with
   * {@link ProjectionIndexRowGroupCodec#sumPacked} than with
   * {@link ProjectionIndexRowGroupCodec#sumPaired}.
   */
  static final int WIDEST_ROLLING_SUM = 16;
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
  private static final LongAdder CODES_SUMMED_ROLLING = new LongAdder();
  private static final LongAdder CODES_SUMMED_IN_PAIRS = new LongAdder();
  private static final LongAdder SLOTS_PROBED = new LongAdder();

  /** No code of a lane is as large: a literal beyond every cell translates to it. */
  private static final long BEYOND_EVERY_CODE = 1L << ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH;

  private static final class Scratch {
    /** Entries of the dictionary being written or read. */
    final long[] entries = new long[MAX_ENTRIES];
    final long[] slotCells = new long[SLOTS];
    /** Position in {@link #entries} plus one; zero marks a free slot. */
    final short[] slotEntries = new short[SLOTS];
  }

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
      ProjectionIndexRowGroupCodec.encodeForBitPacked(out, values, rowCount);
      return;
    }
    final int segmentHead = out.size() + HEAD_BYTES;
    final int mostBytes = 9 * (segmentHead + runBytes(rowCount, plainWidth)) / 10;

    final long divisor = commonDivisor(values, rowCount, min);
    final int divisorWidth = ProjectionIndexRowGroupCodec.widthOf((max - min) / divisor);
    final int divisorBytes = divisor > 1 && divisorWidth <= ProjectionIndexRowGroupCodec.MAX_PAIRED_WIDTH
        ? segmentHead + DIVISOR_BYTES + runBytes(rowCount, divisorWidth)
        : Integer.MAX_VALUE;

    final Scratch scratch = SCRATCH.get();
    final int entries = collectEntries(scratch, values, rowCount, segmentHead, Math.min(mostBytes, divisorBytes - 1));
    if (entries > 0) {
      writeDictionary(out, scratch, values, rowCount, entries);
    } else if (divisorBytes <= mostBytes) {
      writeDivisor(out, values, rowCount, min, divisor, divisorWidth);
    } else {
      ProjectionIndexRowGroupCodec.encodeForBitPacked(out, values, rowCount);
    }
  }

  static int runBytes(final int rowCount, final int width) {
    return (rowCount * width + 7) >>> 3;
  }

  /** Greatest common divisor of the distances to {@code min}, which are below 2^56 and not all 0. */
  private static long commonDivisor(final long[] values, final int rowCount, final long min) {
    long divisor = 0;
    for (int i = 0; i < rowCount && divisor != 1; i++) {
      long rest = values[i] - min;
      while (rest != 0) {
        final long next = divisor % rest;
        divisor = rest;
        rest = next;
      }
    }
    return divisor;
  }

  /**
   * Collect the distinct cells in {@code scratch}, in the order they are met.
   *
   * @return how many there are, or 0 as soon as they are too many or the segment would grow beyond
   *         {@code mostBytes}
   */
  private static int collectEntries(final Scratch scratch, final long[] values, final int rowCount,
      final int segmentHead, final int mostBytes) {
    Arrays.fill(scratch.slotEntries, (short) 0);
    final int mostEntries = Math.min(MAX_ENTRIES, rowCount / ROWS_PER_ENTRY);
    int entries = 0;
    for (int i = 0; i < rowCount; i++) {
      final long cell = values[i];
      final int slot = slotOf(scratch, cell);
      if (scratch.slotEntries[slot] == 0) {
        if (entries == mostEntries || segmentHead + 1 + entries * Long.BYTES
            + runBytes(rowCount, ProjectionIndexRowGroupCodec.widthOf(entries)) > mostBytes) {
          return 0;
        }
        scratch.slotCells[slot] = cell;
        scratch.entries[entries++] = cell;
        scratch.slotEntries[slot] = (short) entries;
      }
    }
    return entries;
  }

  /** The slot that holds {@code cell}, or the free one it belongs in. */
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

  private static void writeDictionary(final ByteArrayOutputStream out, final Scratch scratch, final long[] values,
      final int rowCount, final int entries) {
    Arrays.sort(scratch.entries, 0, entries);
    ProjectionIndexRowGroupCodec.putLongLE(out, scratch.entries[0]);
    out.write(SELECTOR_DICTIONARY);
    out.write(entries - 1);
    for (int entry = 0; entry < entries; entry++) {
      scratch.slotEntries[slotOf(scratch, scratch.entries[entry])] = (short) (entry + 1);
      if (entry > 0) {
        ProjectionIndexRowGroupCodec.putLongLE(out, scratch.entries[entry]);
      }
    }
    final int width = ProjectionIndexRowGroupCodec.widthOf(entries - 1L);
    final BitWriter codes = new BitWriter(out);
    for (int i = 0; i < rowCount; i++) {
      codes.write(scratch.slotEntries[slotOf(scratch, values[i])] - 1L, width);
    }
    codes.flush();
  }

  private static void writeDivisor(final ByteArrayOutputStream out, final long[] values, final int rowCount,
      final long base, final long divisor, final int width) {
    ProjectionIndexRowGroupCodec.putLongLE(out, base);
    out.write(SELECTOR_DIVISOR);
    ProjectionIndexRowGroupCodec.putLongLE(out, divisor);
    out.write(width);
    final BitWriter codes = new BitWriter(out);
    for (int i = 0; i < rowCount; i++) {
      codes.write((values[i] - base) / divisor, width);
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

  /**
   * Wrapped sum of {@code count} codes of a divisor lane, by the loop that is cheaper for the width.
   */
  static long sumCodes(final byte[] segment, final int from, final int count, final int width) {
    if (width > WIDEST_ROLLING_SUM) {
      if (ProjectionColumnStore.segmentDiagEnabled()) {
        CODES_SUMMED_IN_PAIRS.add(count);
      }
      return ProjectionIndexRowGroupCodec.sumPaired(segment, from, count, width);
    }
    if (ProjectionColumnStore.segmentDiagEnabled()) {
      CODES_SUMMED_ROLLING.add(count);
    }
    return ProjectionIndexRowGroupCodec.sumPacked(segment, from, count, width);
  }

  static long codesSummedRolling() {
    return CODES_SUMMED_ROLLING.sum();
  }

  static long codesSummedInPairs() {
    return CODES_SUMMED_IN_PAIRS.sum();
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
