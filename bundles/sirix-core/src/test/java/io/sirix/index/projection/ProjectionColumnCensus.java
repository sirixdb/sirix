/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.Writer;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.TreeMap;

/**
 * Counts the bytes of every projection column segment in the page store of one or more resources.
 *
 * <p>
 * The page store is walked frame by frame, so every revision's copy of a segment counts. A segment
 * lies in an overflow page of its own (kind 9), or, up to 512 bytes, in an index leaf (kind 12).
 * For each integer lane the program also computes, from the decoded values, what other encodings
 * would take. Those figures are computed and not written.
 * </p>
 *
 * <pre>
 * java ... io.sirix.index.projection.ProjectionColumnCensus store/data/sirix.data ...
 * </pre>
 */
public final class ProjectionColumnCensus {

  private static final int OVERFLOW_KIND = 9;
  private static final int HOT_LEAF_KIND = 12;
  private static final int PROJECTION_FLAG = 0x02;
  private static final int COMPRESSED_FLAG = 0x01;
  /** {@code base:i64, selector:u8} in front of every form. */
  private static final int PLAIN_HEAD = 9;
  private static final int SECONDS_PER_DAY = 86_400;
  private static final int SECONDS_PER_MINUTE = 60;

  /** One line of the report: how many segments, and their bytes under each form. */
  private static final class Lane {
    long segments;
    long outerCodecSegments;
    long payload;
    long stored;
    long values;
    long divisor;
    long dictionaryRaw;
    long dictionaryPacked;
    long daySplit;
    /** The shortest of plain, divisor and dictionary without any of the limits of FMT-240. */
    long unlimited;
    long divisorSegments;
    long dictionarySegments;
  }

  private final TreeMap<String, Lane> lanes = new TreeMap<>();
  private long fileBytes;

  private ProjectionColumnCensus() {}

  public static void main(final String[] args) throws IOException {
    if (args.length == 0) {
      throw new IllegalArgumentException("usage: ProjectionColumnCensus <sirix.data>...");
    }
    final ProjectionColumnCensus census = new ProjectionColumnCensus();
    for (final String file : args) {
      census.walk(Path.of(file));
    }
    census.report();
  }

  private void walk(final Path file) throws IOException {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder("census").build();
    try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
      final ByteBuffer length = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
      long offset = IOStorage.DATA_REGION_START;
      long end = offset;
      while (offset + Integer.BYTES < channel.size()) {
        length.clear();
        channel.read(length, offset);
        final int bytes = length.getInt(0);
        if (bytes <= 0) {
          // Padding in front of an aligned frame, or the zero-filled tail.
          offset += Writer.PAGE_FRAGMENT_BYTE_ALIGN;
          continue;
        }
        final byte[] frame = new byte[bytes];
        final ByteBuffer target = ByteBuffer.wrap(frame);
        while (target.hasRemaining()) {
          if (channel.read(target, offset + Integer.BYTES + target.position()) < 0) {
            throw new IOException("frame at " + offset + " runs past the file");
          }
        }
        visit(config, frame);
        final long align = Writer.PAGE_FRAGMENT_BYTE_ALIGN;
        offset = (offset + Integer.BYTES + bytes + align - 1) & -align;
        end = offset;
      }
      // The file is extended in steps, so its length says less than the end of the last frame.
      fileBytes += end;
    }
  }

  private void visit(final ResourceConfiguration config, final byte[] frame) throws IOException {
    if (frame[0] == OVERFLOW_KIND && (frame[2] & PROJECTION_FLAG) != 0) {
      final OverflowPage page = (OverflowPage) new PagePersister().deserializePage(config, new ByteArrayBytesIn(frame),
          SerializationType.DATA);
      final byte[] payload = page.getDataBytes();
      final int stored = (Integer.BYTES + frame.length + 7) & -8;
      count(payload, stored, (frame[2] & COMPRESSED_FLAG) != 0, "page");
    } else if (frame[0] == HOT_LEAF_KIND) {
      // Slot value: u16 length, discriminator 0 (inline), then the segment itself.
      for (int at = 3; at + ProjectionIndexColumnSegmentCodec.SEGMENT_HEADER_BYTES <= frame.length; at++) {
        if (ProjectionIndexRowGroupCodec.getIntLE(frame, at) != ProjectionIndexColumnSegmentCodec.SEGMENT_MAGIC
            || frame[at - 1] != 0) {
          continue;
        }
        final int size = ((frame[at - 3] & 0xFF) | (frame[at - 2] & 0xFF) << 8) - 1;
        if (size < ProjectionIndexColumnSegmentCodec.SEGMENT_HEADER_BYTES || at + size > frame.length) {
          continue;
        }
        count(Arrays.copyOfRange(frame, at, at + size), size + 3, false, "leaf");
        at += size - 1;
      }
    }
  }

  private Lane lane(final String name) {
    return lanes.computeIfAbsent(name, ignored -> new Lane());
  }

  private void count(final byte[] payload, final int stored, final boolean outerCodec, final String place) {
    if (payload.length < ProjectionIndexColumnSegmentCodec.SEGMENT_HEADER_BYTES
        || ProjectionIndexRowGroupCodec.getIntLE(payload, 0) != ProjectionIndexColumnSegmentCodec.SEGMENT_MAGIC) {
      add(lane("other projection payload"), payload.length, stored, outerCodec);
      return;
    }
    final String kind = switch (payload[5]) {
      case ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS -> "KEYS";
      case ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY -> "BODY";
      case ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT -> "DICT";
      case ProjectionIndexColumnSegmentCodec.SEG_KIND_SET_COUNTS -> "SET_COUNTS";
      case ProjectionIndexColumnSegmentCodec.SEG_KIND_STRING_BLOOM -> "BLOOM";
      default -> "DICT_HASHES";
    };
    if (payload[5] != ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY
        || payload.length <= ProjectionIndexColumnSegmentCodec.BODY_PRESENCE_MARKER_OFFSET + PLAIN_HEAD) {
      add(lane(kind + " (" + place + ")"), payload.length, stored, outerCodec);
      return;
    }
    countIntegerBody(payload, stored, outerCodec, place);
  }

  private static void add(final Lane lane, final int payload, final int stored, final boolean outerCodec) {
    lane.segments++;
    lane.payload += payload;
    lane.stored += stored;
    if (outerCodec) {
      lane.outerCodecSegments++;
    }
  }

  /**
   * A BODY names no column and no row count, so both are derived: the packed length bounds the rows,
   * and a lane whose packing base lies between 2001 and 2100 in epoch seconds is called a timestamp.
   * The bounds in the header cannot decide it: a column of {@code Z} times keeps the empty pair
   * there.
   */
  private void countIntegerBody(final byte[] body, final int stored, final boolean outerCodec, final String place) {
    final long min = ProjectionIndexRowGroupCodec.getLongLE(body, 7);
    final long max = ProjectionIndexRowGroupCodec.getLongLE(body, 15);
    final int marker = ProjectionIndexColumnSegmentCodec.BODY_PRESENCE_MARKER_OFFSET
        + presenceBytes(body, ProjectionIndexColumnSegmentCodec.BODY_PRESENCE_MARKER_OFFSET);
    final int laneAt = marker + 1;
    if (marker < 0 || laneAt + PLAIN_HEAD >= body.length) {
      add(lane("BODY without present cells (" + place + ")"), body.length, stored, outerCodec);
      return;
    }
    final int selector = body[laneAt + PLAIN_HEAD - 1] & 0xFF;
    final int width = codeWidth(body, laneAt);
    final long base = ProjectionIndexRowGroupCodec.getLongLE(body, laneAt);
    if (width < 1 || base != min && min <= max) {
      add(lane("BODY constant, boolean or escaped (" + place + ")"), body.length, stored, outerCodec);
      return;
    }
    final int rows =
        Math.min(ProjectionIndexRowGroupPage.MAX_ROWS, (int) ((body.length - codesAt(body, laneAt)) * 8L / width));
    final long[] values = ProjectionIndexRowGroupCodec.decodeForBitPackedColumn(
        new ProjectionIndexRowGroupCodec.Cursor(body, laneAt), rows);
    final boolean timestamp = base > 978_307_200L && base < 4_102_444_800L;
    final Lane lane = lane((timestamp
        ? "BODY timestamp, " + unit(values) + " ("
        : selector == Long.SIZE
            ? "BODY integer, 64 bits ("
            : "BODY integer (")
        + place + ")");
    lane.values += rows;
    lane.segments++;
    lane.payload += body.length;
    lane.stored += stored;
    if (outerCodec) {
      lane.outerCodecSegments++;
    }
    if (selector == ProjectionIntegerForms.SELECTOR_DIVISOR) {
      lane.divisorSegments++;
    } else if (selector == ProjectionIntegerForms.SELECTOR_DICTIONARY) {
      lane.dictionarySegments++;
    }
    final int plain = plainBytes(values);
    final int fixed = laneAt;
    final int divisor = divisorBytes(values);
    final int dictionaryRaw = dictionaryBytes(values, false);
    final int dictionaryPacked = dictionaryBytes(values, true);
    lane.divisor += Math.min(plain, divisor) + fixed;
    lane.dictionaryRaw += Math.min(plain, dictionaryRaw) + fixed;
    lane.dictionaryPacked += Math.min(plain, dictionaryPacked) + fixed;
    lane.daySplit += Math.min(plain, timestamp
        ? splitBytes(values)
        : plain) + fixed;
    lane.unlimited += Math.min(plain, Math.min(divisor, dictionaryRaw)) + fixed;
  }

  /** Bits of one code of the lane at {@code laneAt}; 0 for a constant or a form of another kind. */
  private static int codeWidth(final byte[] body, final int laneAt) {
    final int selector = body[laneAt + PLAIN_HEAD - 1] & 0xFF;
    return switch (selector) {
      case ProjectionIntegerForms.SELECTOR_DIVISOR -> body[laneAt + PLAIN_HEAD + Long.BYTES] & 0xFF;
      case ProjectionIntegerForms.SELECTOR_DICTIONARY ->
        ProjectionIntegerForms.codeWidth((body[laneAt + PLAIN_HEAD] & 0xFF) + 1);
      default -> selector <= Long.SIZE
          ? selector
          : 0;
    };
  }

  /** Where the codes of the lane at {@code laneAt} start. */
  private static int codesAt(final byte[] body, final int laneAt) {
    final int at = laneAt + PLAIN_HEAD;
    return switch (body[at - 1] & 0xFF) {
      case ProjectionIntegerForms.SELECTOR_DIVISOR -> at + ProjectionIntegerForms.DIVISOR_BYTES;
      case ProjectionIntegerForms.SELECTOR_DICTIONARY -> ProjectionIntegerForms.codesOf(at, (body[at] & 0xFF) + 1);
      default -> at;
    };
  }

  /**
   * Bytes of presence words behind the marker at {@code at}. The row count is not in the BODY, so it
   * is the only one of the sixteen word counts under which the packed run ends with the segment.
   */
  private static int presenceBytes(final byte[] body, final int at) {
    if (body[at] == 0) {
      return 0;
    }
    for (int words = ProjectionIndexRowGroupPage.MAX_ROWS >>> 6; body[at] == 2 && words > 0; words--) {
      final int head = at + 1 + (words << 3);
      if (head + PLAIN_HEAD + ProjectionIntegerForms.DIVISOR_BYTES >= body.length) {
        continue;
      }
      final int width = codeWidth(body, head);
      final int packed = body.length - codesAt(body, head);
      if (width > 0 && packed > packed((words - 1) << 6, width) && packed <= packed(words << 6, width)) {
        return words << 3;
      }
    }
    return Integer.MIN_VALUE;
  }

  /** The coarsest unit every time of the segment is a whole number of. */
  private static String unit(final long[] values) {
    boolean days = true;
    boolean minutes = true;
    for (final long value : values) {
      days &= value % SECONDS_PER_DAY == 0;
      minutes &= value % SECONDS_PER_MINUTE == 0;
    }
    return days
        ? "whole days"
        : minutes
            ? "whole minutes"
            : "seconds";
  }

  private static int packed(final int count, final int width) {
    return (count * width + 7) >>> 3;
  }

  /** What the plain form of the values takes. */
  private static int plainBytes(final long[] values) {
    final long min = Arrays.stream(values).min().orElseThrow();
    final long max = Arrays.stream(values).max().orElseThrow();
    return PLAIN_HEAD + packed(values.length, ProjectionIndexRowGroupCodec.rangeWidth(min, max));
  }

  /** base, selector, divisor:i64, width, packed quotients. */
  private static int divisorBytes(final long[] values) {
    return PLAIN_HEAD + Long.BYTES + 1 + packed(values.length, quotientWidth(values));
  }

  private static int quotientWidth(final long[] values) {
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (final long value : values) {
      min = Math.min(min, value);
      max = Math.max(max, value);
    }
    long divisor = 0;
    for (final long value : values) {
      long a = value - min;
      while (a != 0) {
        final long rest = Long.remainderUnsigned(divisor, a);
        divisor = a;
        a = rest;
      }
    }
    return divisor == 0
        ? 0
        : ProjectionIndexRowGroupCodec.widthOf(Long.divideUnsigned(max - min, divisor));
  }

  /** Sorted distinct values, raw in eight bytes or packed like a column, then packed codes. */
  private static int dictionaryBytes(final long[] values, final boolean packedEntries) {
    final long[] sorted = values.clone();
    Arrays.sort(sorted);
    int distinct = 1;
    for (int i = 1; i < sorted.length; i++) {
      if (sorted[i] != sorted[distinct - 1]) {
        sorted[distinct++] = sorted[i];
      }
    }
    final long[] entries = Arrays.copyOf(sorted, distinct);
    final int entryBytes = packedEntries
        ? divisorBytes(entries)
        : distinct * Long.BYTES;
    return PLAIN_HEAD + 1 + entryBytes - (packedEntries
        ? 0
        : Long.BYTES) + packed(values.length, ProjectionIndexRowGroupCodec.widthOf(distinct - 1L));
  }

  /** Day and second of the day as two lanes, each in its own smallest form. */
  private static int splitBytes(final long[] values) {
    final long[] days = new long[values.length];
    final long[] seconds = new long[values.length];
    for (int i = 0; i < values.length; i++) {
      days[i] = Math.floorDiv(values[i], SECONDS_PER_DAY);
      seconds[i] = Math.floorMod(values[i], SECONDS_PER_DAY);
    }
    return 1 + smallest(days) + smallest(seconds);
  }

  private static int smallest(final long[] values) {
    return Math.min(divisorBytes(values), dictionaryBytes(values, true));
  }

  private void report() {
    System.out.printf("page stores: %,d bytes up to the last frame%n", fileBytes);
    System.out.printf("%-36s %9s %8s %12s %12s | %12s %12s %12s %12s %12s | %7s %7s %6s%n", "lane", "segments", "outer",
        "payload", "stored", "divisor", "dict raw", "dict packed", "day+second", "unlimited", "div", "dict", "b/val");
    long stored = 0;
    for (final var entry : lanes.entrySet()) {
      final Lane lane = entry.getValue();
      stored += lane.stored;
      System.out.printf("%-36s %,9d %,8d %,12d %,12d | %,12d %,12d %,12d %,12d %,12d | %,7d %,7d %6.2f%n",
          entry.getKey(), lane.segments, lane.outerCodecSegments, lane.payload, lane.stored, lane.divisor,
          lane.dictionaryRaw, lane.dictionaryPacked, lane.daySplit, lane.unlimited, lane.divisorSegments,
          lane.dictionarySegments, lane.values == 0
              ? 0.0
              : 8.0 * lane.stored / lane.values);
    }
    System.out.printf("%-36s %,12d stored%n", "total", stored);
  }
}
