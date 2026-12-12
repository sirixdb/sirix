/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * The descendant-count field of a container record (FMT-501): one unsigned LEB128 varint of minimal
 * length, seven value bits per byte, least significant group first, the high bit set on every byte
 * but the last. Counts 0 to 127 take one byte.
 *
 * <p>
 * The same field is written by the record codec in {@link NodeKind} and by the slotted-heap
 * layouts, and it is the only encoding of a count. Decoding is strict (FMT-207): a field that is
 * not minimal, that runs past its record or that would encode more than 2<sup>63</sup> &minus; 1 is
 * refused, never read as some other number. Whether a record carries the field at all is the
 * resource's {@code descendantCounts} setting and is decided by the caller.
 */
public final class DescendantCountCodec {

  /**
   * The longest legal field. 2<sup>63</sup> &minus; 1 takes nine bytes; every ten-byte field encodes
   * 2<sup>63</sup> or more, or is not minimal.
   */
  public static final int MAX_WIDTH = 9;

  private DescendantCountCodec() {
    throw new AssertionError("no instances");
  }

  /**
   * The writer's refusal of a negative count. It is checked before any page state changes.
   *
   * @param count the count to store
   * @return {@code count}
   * @throws IllegalArgumentException if {@code count} is negative
   */
  // Sonar S6416: refusing a count below zero is this method's contract (TXN-902). The flows the
  // analyser reports start in decrementDescendantCount, which no code calls.
  @SuppressWarnings("javabugs:S6416")
  public static long requireStorable(final long count) {
    if (count < 0) {
      throw new IllegalArgumentException("A descendant count must not be negative: " + count);
    }
    return count;
  }

  /**
   * @param count a non-negative count
   * @return the number of bytes its field takes, 1 to {@link #MAX_WIDTH}
   */
  public static int width(final long count) {
    // 64 - nlz is the number of significant bits; zero still takes one group.
    return (70 - Long.numberOfLeadingZeros(count | 1L)) / 7;
  }

  /**
   * Appends the field to a record image.
   *
   * @param sink the record image under construction
   * @param count the count to store
   * @throws IllegalArgumentException if {@code count} is negative
   */
  public static void encode(final BytesOut<?> sink, final long count) {
    DeltaVarIntCodec.encodeUnsignedLong(sink, requireStorable(count));
  }

  /**
   * Reads the field from a record image.
   *
   * @param source the record image, positioned at the field
   * @return the count
   * @throws IllegalStateException if the field is malformed
   */
  public static long decode(final BytesIn<?> source) {
    if (source.remaining() < 1) {
      throw truncated();
    }
    final byte first = source.readByte();
    if (first >= 0) {
      return first;
    }
    long count = first & 0x7FL;
    for (int index = 1; index < MAX_WIDTH; index++) {
      if (source.remaining() < 1) {
        throw truncated();
      }
      final byte next = source.readByte();
      count |= (next & 0x7FL) << (7 * index);
      if (next >= 0) {
        if (next == 0) {
          throw notMinimal();
        }
        return count;
      }
    }
    throw tooLong();
  }

  /**
   * Writes the field into a slotted-heap record.
   *
   * @param target the page memory
   * @param offset the absolute offset of the field
   * @param count a count already checked with {@link #requireStorable(long)}
   * @return the number of bytes written
   */
  public static int write(final MemorySegment target, final long offset, final long count) {
    return DeltaVarIntCodec.writeVarLongToSegment(target, offset, count);
  }

  /**
   * The encoder a bound record hands to its page when a count needs a different number of bytes than
   * the stored one. It is one object per thread, reused for every width change, because a lambda that
   * captures the count is a new object each time and count maintenance must not allocate per record.
   * The page calls the encoder once, before the resize returns, so the next width change on the
   * thread can take it over.
   *
   * @param count a count already checked with {@link #requireStorable(long)}
   * @return the calling thread's encoder, set to write {@code count}
   */
  public static DeltaVarIntCodec.FieldEncoder widthChangeEncoder(final long count) {
    final WidthChangeEncoder encoder = WIDTH_CHANGE_ENCODER.get();
    encoder.count = count;
    return encoder;
  }

  // One encoder holding a single long lives with the thread; it retains no page, record or resource.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<WidthChangeEncoder> WIDTH_CHANGE_ENCODER =
      ThreadLocal.withInitial(WidthChangeEncoder::new);

  /** Writes the count it was last set to; see {@link #widthChangeEncoder(long)}. */
  private static final class WidthChangeEncoder implements DeltaVarIntCodec.FieldEncoder {
    private long count;

    @Override
    public int encode(final MemorySegment target, final long offset) {
      return write(target, offset, count);
    }
  }

  /**
   * Writes the count into a bound record's field without moving the fields after it. The field
   * occupies exactly the bytes from {@code offset} up to {@code end}, as the record's field table and
   * length state them. This is the only decision of how a count reaches a bound record.
   *
   * @param target the page memory
   * @param offset the absolute offset of the field
   * @param end the absolute offset one past the field
   * @param count a count already checked with {@link #requireStorable(long)}
   * @return {@code true} when the field holds the count, which includes a field of no bytes: that is
   *         a record of a resource without descendant counts and has nothing to write. {@code false}
   *         when the count needs a field of another width, so the caller must widen or narrow the
   *         field before the count can be stored.
   */
  public static boolean writeInPlace(final MemorySegment target, final long offset, final long end, final long count) {
    final int currentWidth = (int) (end - offset);
    if (currentWidth == 0) {
      // The resource stores no descendant counts (FMT-501): the record has no field to write.
      return true;
    }
    if (width(count) != currentWidth) {
      return false;
    }
    write(target, offset, count);
    return true;
  }

  /**
   * Reads the field of a slotted-heap record. The field occupies exactly the bytes from
   * {@code offset} up to {@code end}, as the record's field table and length state them.
   *
   * @param source the page memory
   * @param offset the absolute offset of the field
   * @param end the absolute offset one past the field
   * @return the count
   * @throws IllegalStateException if the field is malformed
   */
  public static long read(final MemorySegment source, final long offset, final long end) {
    final long width = end - offset;
    if (width == 1) {
      final byte only = source.get(ValueLayout.JAVA_BYTE, offset);
      if (only >= 0) {
        return only;
      }
      throw truncated();
    }
    if (width > MAX_WIDTH) {
      throw tooLong();
    }
    if (width <= 0) {
      throw truncated();
    }
    long count = 0;
    final int last = (int) width - 1;
    for (int index = 0; index < last; index++) {
      final byte next = source.get(ValueLayout.JAVA_BYTE, offset + index);
      if (next >= 0) {
        throw new IllegalStateException(
            "Malformed descendant-count field: it ends before the bytes its record gives it");
      }
      count |= (next & 0x7FL) << (7 * index);
    }
    final byte terminator = source.get(ValueLayout.JAVA_BYTE, offset + last);
    if (terminator < 0) {
      throw truncated();
    }
    if (terminator == 0) {
      throw notMinimal();
    }
    return count | ((long) terminator << (7 * last));
  }

  /**
   * Reads the count of a bound slotted-heap record whose field occupies {@code [offset, end)}. A
   * field of no bytes is a record of a resource without descendant counts and reads as zero.
   *
   * @param source the page memory
   * @param offset the absolute offset of the field
   * @param end the absolute offset one past the field
   * @return the stored count, or zero when the record has no count field
   * @throws IllegalStateException if the field is malformed
   */
  public static long readField(final MemorySegment source, final long offset, final long end) {
    return offset == end
        ? 0L
        : read(source, offset, end);
  }

  private static IllegalStateException truncated() {
    return new IllegalStateException("Malformed descendant-count field: it does not end within its record");
  }

  private static IllegalStateException notMinimal() {
    return new IllegalStateException("Malformed descendant-count field: its encoding is not minimal");
  }

  private static IllegalStateException tooLong() {
    return new IllegalStateException(
        "Malformed descendant-count field: longer than " + MAX_WIDTH + " bytes, so it would encode more than 2^63 - 1");
  }
}
