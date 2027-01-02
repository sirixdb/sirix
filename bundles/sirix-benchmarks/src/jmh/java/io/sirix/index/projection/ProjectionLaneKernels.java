/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.index.projection.ProjectionIndexRowGroupCodec.Cursor;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.index.projection.ProjectionIndexScan.Op;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.function.LongSupplier;

/**
 * The integer lane of a projection alone, without a store, for {@code projection-forms-timing.sh}:
 * every operation on a lane over every shape that is a worst case of a form (FMT-240). Uses only
 * what the commit before that rule has too.
 */
public final class ProjectionLaneKernels {

  /** Row groups per operation. */
  public static final int GROUPS = 16;

  private static final int LANE = 24;

  private ProjectionLaneKernels() {}

  private static Cursor atLane(final Cursor cursor) {
    cursor.skip(LANE - cursor.position());
    return cursor;
  }

  /** {@code operation} over {@link #GROUPS} row groups of {@code rows} rows of {@code shape}. */
  public static LongSupplier operation(final String shape, final int rows, final String operation) {
    final List<EncodedRowGroup> groups = new ArrayList<>(GROUPS);
    final ProjectionIndexRowGroupPage[] pages = new ProjectionIndexRowGroupPage[GROUPS];
    // Made once: whether the JIT gets by without a cursor made for each lane varies with the process.
    final Cursor[] cursors = new Cursor[GROUPS];
    long[] sorted = null;
    for (int group = 0; group < GROUPS; group++) {
      final long[] values = values(shape, rows, group + 7L);
      pages[group] = page(values);
      groups.add(ProjectionIndexColumnSegmentCodec.encode(page(values).serialize()));
      cursors[group] = new Cursor(body(groups.get(group)), LANE);
      if (group == 0) {
        sorted = values;
        Arrays.sort(sorted);
      }
    }
    final long low = sorted[rows / 4];
    final long middle = sorted[rows / 2];
    final long high = sorted[3 * rows / 4];
    return switch (operation) {
      case "sum" -> aggregate(groups, 3);
      case "minmax" -> aggregate(groups, 12);
      case "sumwhere" -> aggregate(groups, 3, ColumnPredicate.numeric(0, Op.GT, middle));
      case "greater" -> count(groups, ColumnPredicate.numeric(0, Op.GT, middle));
      case "equal" -> count(groups, ColumnPredicate.numeric(0, Op.EQ, middle));
      case "between" -> count(groups, ColumnPredicate.numericBetween(0, Op.GE, low, Op.LT, high));
      // No row passes, which the zone map of each group decides.
      case "none" -> count(groups, ColumnPredicate.numeric(0, Op.GT, Long.MAX_VALUE - 1));
      case "decode" -> {
        final long[] target = new long[rows];
        yield () -> {
          for (final Cursor cursor : cursors) {
            ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(atLane(cursor), rows, target);
          }
          return target[rows - 1];
        };
      }
      case "slab" -> {
        final MemorySegment target = Arena.global().allocate((long) Long.BYTES * rows, 64);
        yield () -> {
          for (final Cursor cursor : cursors) {
            ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(atLane(cursor), rows, target, 0L);
          }
          return target.byteSize();
        };
      }
      case "encode" -> {
        final var workspace = new ProjectionIndexColumnSegmentCodec.EncodeWorkspace();
        yield () -> {
          long segments = 0;
          for (final ProjectionIndexRowGroupPage page : pages) {
            segments += ProjectionIndexColumnSegmentCodec.encode(page, workspace).segments().length;
          }
          return segments;
        };
      }
      default -> throw new IllegalArgumentException("no operation " + operation);
    };
  }

  /** Bytes of the lane's segment in the first row group. */
  public static int bytes(final String shape, final int rows) {
    return body(ProjectionIndexColumnSegmentCodec.encode(page(values(shape, rows, 7L)).serialize())).length;
  }

  private static LongSupplier aggregate(final List<EncodedRowGroup> groups, final int aggregates,
      final ColumnPredicate... predicates) {
    final Store store = store(groups);
    final long[] result = new long[4];
    return () -> {
      result[0] = 0;
      result[1] = 0;
      result[2] = Long.MAX_VALUE;
      result[3] = Long.MIN_VALUE;
      ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns, predicates, 0, result, store.fetcher,
          aggregates);
      return result[1] ^ result[2];
    };
  }

  private static LongSupplier count(final List<EncodedRowGroup> groups, final ColumnPredicate... predicates) {
    final Store store = store(groups);
    return () -> ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns, predicates, store.fetcher);
  }

  private static long[] values(final String shape, final int rows, final long seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final int entries = Math.min(256, rows / 4);
    // The same in every row group, so that a literal of the first is an entry of all. 44 bits, because
    // the scan refuses a sum that its zone maps cannot prove to fit a long.
    final long[] dictionary = new SplittableRandom(entries).longs(entries + 1).map(value -> value >>> 20).toArray();
    final long[] values = new long[rows];
    for (int row = 0; row < rows; row++) {
      values[row] = switch (shape) {
        case "time" -> 1_700_000_000_000L + 37_000L * row + random.nextInt(37_000);
        case "day" -> 1_700_006_400L + 86_400L * random.nextInt(1_000);
        case "status" -> dictionary[random.nextInt(8)];
        // The most entries a dictionary may have.
        case "dict" -> dictionary[row < entries
            ? row
            : random.nextInt(entries)];
        // One entry too many, found in the last row.
        case "late" -> dictionary[row < entries
            ? row
            : row == rows - 1
                ? entries
                : random.nextInt(entries)];
        case "wide" -> 1_000L * (row < 2
            ? row * ((1L << 28) - 1)
            : random.nextInt(1 << 28));
        case "narrow" -> 1_000L * (row < 2
            ? row
            : random.nextInt(2));
        case "even" -> 2 * (random.nextLong() >>> 25);
        // Plain codes a sum adds up eight, four and two at a time.
        case "small" -> random.nextInt(16);
        case "quantity" -> random.nextInt(1 << 10);
        case "amount" -> random.nextInt(1 << 20);
        // The widest plain codes, for which loading a word once saves least.
        case "huge" -> random.nextLong() >>> 8;
        // The next value every 32 rows.
        case "runs" -> dictionary[(row >>> 5) * 5 & 7];
        case "one" -> 7;
        default -> throw new IllegalArgumentException("no shape " + shape);
      };
    }
    return values;
  }

  private static ProjectionIndexRowGroupPage page(final long[] values) {
    final ProjectionIndexRowGroupPage page =
        new ProjectionIndexRowGroupPage(new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG});
    final boolean[] no = new boolean[1];
    final boolean[] yes = {true};
    for (int row = 0; row < values.length; row++) {
      page.appendRow(row + 1L, new long[] {values[row]}, no, new String[1], yes, no, no, no);
    }
    return page;
  }

  private static byte[] body(final EncodedRowGroup group) {
    final int body = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(0);
    for (int segment = 0; segment < group.columnSegmentIds().length; segment++) {
      if (group.columnSegmentIds()[segment] == body) {
        return group.segments()[segment];
      }
    }
    throw new IllegalStateException("the row group has no body segment");
  }

  private record Store(ProjectionColumnStore columns, ProjectionColumnStore.ColumnSegmentFetcher fetcher) {
  }

  private static Store store(final List<EncodedRowGroup> groups) {
    final List<byte[]> segments = new ArrayList<>();
    final List<ProjectionIndexHOTStorage.RowGroupDirectory> directories = new ArrayList<>();
    for (int index = 0; index < groups.size(); index++) {
      final EncodedRowGroup group = groups.get(index);
      final long[] offsets = new long[group.segments().length];
      for (int segment = 0; segment < offsets.length; segment++) {
        segments.add(group.segments()[segment]);
        offsets[segment] = segments.size();
      }
      directories.add(new ProjectionIndexHOTStorage.RowGroupDirectory(index + 1, group.descriptor(),
          group.columnSegmentIds(), offsets, new byte[offsets.length][]));
    }
    return new Store(new ProjectionColumnStore(directories),
        wanted -> Arrays.stream(wanted).mapToObj(offset -> segments.get((int) offset - 1)).toArray(byte[][]::new));
  }
}
