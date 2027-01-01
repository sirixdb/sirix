package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateSpec;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Work of aggregate point reads over fixed parts: chunks read, bytes allocated and bytes stored.
 *
 * <p>
 * The limits are the counts of the replaced eight-byte form (format 5) for the same histories, so
 * the narrow form can never cost a read more than that form did.
 */
@Isolated
final class TemporalAggregatePointWorkBudgetTest {
  private static final long DAY = 1L << 27;
  private static final int EXTREMA = TemporalAggregateSpec.MIN | TemporalAggregateSpec.MAX;

  /** Work of one series of reads. */
  record Work(long bytes, long chunks, long allocated, long answers) {
  }

  /** Many small groups with extrema over whole days: one checkpoint and four corrections each. */
  @Test
  @Verifies("FMT-605")
  void smallGroupsOverWholeDays() {
    assertWithin(new Work(786_208, 24_667, 26_379_792, 8_886_194_823_843_967_427L), smallGroups());
  }

  static Work smallGroups() {
    final TemporalAggregateParts parts = parts(new TemporalAggregateSpec.Lane(1, -1, EXTREMA));
    final Series series = new Series(parts);
    for (int group = 0; group < 200; group++) {
      final SplittableRandom random = new SplittableRandom(group);
      final List<long[]> rows = new ArrayList<>();
      final TemporalAggregateParts.Builder checkpoint = parts.builder();
      for (int row = 0; row < 12; row++) {
        final long from = 19_723 + random.nextInt(4) * 90L;
        rows.add(new long[] {from * DAY, (from + 30 + random.nextInt(4) * 60L) * DAY, 500 + random.nextInt(9_500)});
        checkpoint.add(rows.getLast()[0], rows.getLast()[1], new long[] {rows.getLast()[2]}, 1, 1);
      }
      series.part(checkpoint.encode(true));
      for (int commit = 0; commit < 4; commit++) {
        final TemporalAggregateParts.Builder correction = parts.builder();
        for (int change = 0; change < 2; change++) {
          final long[] row = rows.get(random.nextInt(rows.size()));
          correction.add(row[0], row[1], new long[] {row[2]}, 1, -1);
          row[2] = 500 + random.nextInt(9_500);
          correction.add(row[0], row[1], new long[] {row[2]}, 1, 1);
        }
        series.part(correction.encode(false));
      }
      series.read(random, 19_700 * DAY, 20_100 * DAY, 20);
    }
    return series.work();
  }

  /** Large groups with sums and extrema whose intervals start and end at any second. */
  @Test
  @Verifies("FMT-605")
  void largeGroupsOverTimesOfDay() {
    assertWithin(new Work(8_245_264, 75_019, 156_691_624, -8_046_963_647_172_960_758L), largeGroups());
  }

  static Work largeGroups() {
    final TemporalAggregateParts parts =
        parts(new TemporalAggregateSpec.Lane(1), new TemporalAggregateSpec.Lane(2, -1, TemporalAggregateSpec.SUM));
    final Series series = new Series(parts);
    for (int group = 0; group < 6; group++) {
      final SplittableRandom random = new SplittableRandom(1000 + group);
      final TemporalAggregateParts.Builder checkpoint = parts.builder();
      for (int row = 0; row < 600; row++) {
        change(checkpoint, random);
      }
      series.part(checkpoint.encode(true));
      for (int commit = 0; commit < 5; commit++) {
        final TemporalAggregateParts.Builder correction = parts.builder();
        for (int change = 0; change < 1 + 30 * commit; change++) {
          change(correction, random);
        }
        series.part(correction.encode(false));
      }
      series.read(random, 17_900 * DAY, 21_000 * DAY, 300);
    }
    return series.work();
  }

  /**
   * A read that asks for no extrema takes the totals of a part of one chunk where the store lends it,
   * also where the part has no row at the coordinate: the chunk is not copied and nothing is
   * allocated for it. Five parts of one chunk each, lent from memory outside the heap; a copy of the
   * smallest of them for every fifth read would allocate more than the limit.
   */
  @Test
  @Verifies("FMT-605")
  void totalsOfLentChunksAreReadWithoutACopy() {
    final TemporalAggregateParts parts = parts(new TemporalAggregateSpec.Lane(1, -1, TemporalAggregateSpec.SUM),
        new TemporalAggregateSpec.Lane(2, -1, TemporalAggregateSpec.SUM));
    final SplittableRandom random = new SplittableRandom(605);
    final MemorySegment[] lent = new MemorySegment[5];
    final long[] ids = new long[lent.length];
    long smallest = Long.MAX_VALUE;
    for (int part = 0; part < lent.length; part++) {
      final TemporalAggregateParts.Builder builder = parts.builder();
      for (int row = 0; row < 24; row++) {
        change(builder, random);
      }
      final byte[] stored = builder.encode(part == 0);
      assertEquals(1, TemporalAggregateParts.chunkCount(stored.length));
      assertTrue(stored.length < 2048, "A full chunk is not read where it is stored");
      smallest = Math.min(smallest, stored.length);
      lent[part] = Arena.ofAuto().allocate(stored.length);
      MemorySegment.copy(stored, 0, lent[part], ValueLayout.JAVA_BYTE, 0, stored.length);
      ids[part] = part;
    }
    final TemporalAggregateParts.PointReader reader = parts.reader(new TemporalAggregateParts.LendingStore() {
      @Override
      public byte[] read(final long part, final int chunk) {
        throw new AssertionError("No chunk is copied for totals of parts of one chunk");
      }

      @Override
      public MemorySegment lend(final long part) {
        return lent[(int) part];
      }

      @Override
      public boolean lentIsStored() {
        return true;
      }
    });
    final long all = TemporalAggregateParts.ALL_LANES;
    final int reads = 2_000;
    final long[] points = new long[reads];
    for (int at = 0; at < reads; at++) {
      // Every second coordinate lies before the first endpoint of every part, which has no row there.
      points[at] = at % 2 == 0
          ? (18_000 + random.nextLong(3_400)) * DAY
          : random.nextLong(17_000) * DAY;
    }
    long answers = 0;
    for (int at = 0; at < reads; at++) {
      answers += reader.point(ids, points[at], null, all, all, 0).count();
    }
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long before = threads.getCurrentThreadAllocatedBytes();
    long again = 0;
    for (int at = 0; at < reads; at++) {
      again += reader.point(ids, points[at], null, all, all, 0).count();
    }
    final long allocated = threads.getCurrentThreadAllocatedBytes() - before;
    assertEquals(answers, again);
    assertTrue(answers > 0, "The reads find rows");
    assertTrue(allocated < reads * smallest / 5,
        allocated + " bytes for " + reads + " reads of five parts; the smallest part has " + smallest + " bytes");
  }

  /**
   * The search for an extremum keeps between the reads where it stands in each vector and the value
   * it read there. A read whose vectors fill what the reader keeps exactly allocates no more than the
   * same read of a reader that keeps more, because it has read more parts before: nothing is
   * allocated again. The store hands out the chunks it holds, so every byte allocated is the
   * reader's.
   */
  @Test
  @Verifies("FMT-605")
  void theSearchForAnExtremumKeepsItsPlacesBetweenReads() {
    final TemporalAggregateParts parts = parts(new TemporalAggregateSpec.Lane(1, -1, EXTREMA));
    final SplittableRandom random = new SplittableRandom(606);
    final byte[][] stored = new byte[5][];
    final long[] every = new long[stored.length];
    for (int part = 0; part < stored.length; part++) {
      final TemporalAggregateParts.Builder builder = parts.builder();
      for (int row = 0; row < 24; row++) {
        final long from = (18_000 + random.nextLong(2_900)) * DAY;
        builder.add(from, from + (1 + random.nextLong(400)) * DAY, new long[] {100 + random.nextInt(500_000)}, 1, 1);
      }
      stored[part] = builder.encode(part == 0);
      assertEquals(1, TemporalAggregateParts.chunkCount(stored[part].length));
      every[part] = part;
    }
    final TemporalAggregateParts.Store store = (part, chunk) -> stored[(int) part];
    final long[] first = {0};
    final long all = TemporalAggregateParts.ALL_LANES;
    // A coordinate at which the first part has values and the others have some too.
    long point = -1;
    final TemporalAggregateParts.PointReader probe = parts.reader(store);
    for (long day = 18_000; day < 21_400 && point < 0; day++) {
      final long alone = probe.point(first, day * DAY, null, all, all, all).present(0);
      if (alone != 0 && probe.point(every, day * DAY, null, all, all, all).present(0) > alone) {
        point = day * DAY;
      }
    }
    assertTrue(point >= 0, "The parts overlap somewhere");

    final TemporalAggregateParts.PointReader exact = parts.reader(store);
    final TemporalAggregateParts.PointReader roomy = parts.reader(store);
    // The roomy reader has searched the vectors of all five parts once, the exact one never more
    // than those of the first.
    extrema(roomy, every, point);
    final long wanted = extrema(roomy, first, point);
    final int reads = 2_000;
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long[] allocated = new long[2];
    for (int round = 0; round < 3; round++) {
      for (int which = 0; which < 2; which++) {
        final TemporalAggregateParts.PointReader reader = which == 0
            ? exact
            : roomy;
        final long before = threads.getCurrentThreadAllocatedBytes();
        long sum = 0;
        for (int at = 0; at < reads; at++) {
          sum += extrema(reader, first, point);
        }
        allocated[which] = threads.getCurrentThreadAllocatedBytes() - before;
        assertEquals(wanted * reads, sum);
      }
    }
    // Two arrays for a read would be 40 bytes at least.
    assertTrue(Math.abs(allocated[0] - allocated[1]) < reads * 16L,
        allocated[0] + " bytes with places for the vectors of one part, " + allocated[1] + " with more, for " + reads
            + " reads each");
  }

  private static long extrema(final TemporalAggregateParts.PointReader reader, final long[] ids, final long point) {
    final long all = TemporalAggregateParts.ALL_LANES;
    final AggregateSummary answer = reader.point(ids, point, null, all, all, all);
    return answer.min(0) + answer.max(0);
  }

  private static void change(final TemporalAggregateParts.Builder builder, final SplittableRandom random) {
    final long from = (18_000 + random.nextLong(2_900)) * DAY + random.nextLong(86_400) * 1_000;
    final long to = from + (1 + random.nextLong(400)) * DAY;
    builder.add(from, to, new long[] {100 + random.nextInt(500_000), random.nextInt(1_000) * 17L},
        random.nextInt(10) == 0
            ? 2
            : 3,
        1);
  }

  private static TemporalAggregateParts parts(final TemporalAggregateSpec.Lane... lanes) {
    return new TemporalAggregateParts(new TemporalAggregateSpec(0, List.of(0), List.of(lanes)), 49);
  }

  private static void assertWithin(final Work limit, final Work actual) {
    assertEquals(limit.answers(), actual.answers(), "The answers do not depend on the stored form");
    assertTrue(actual.chunks() <= limit.chunks(), "Chunks read: " + actual + " against " + limit);
    assertTrue(actual.allocated() <= limit.allocated(), "Bytes allocated: " + actual + " against " + limit);
    assertTrue(actual.bytes() <= limit.bytes(), "Bytes stored: " + actual + " against " + limit);
  }

  /** The parts of one group after the other, with a reader for all of them. */
  private static final class Series {
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private final List<byte[]> stored = new ArrayList<>();
    private final TemporalAggregateParts.PointReader reader;
    private int firstOfGroup;
    private long bytes;
    private long chunks;
    private long allocated;
    private long answers;

    private Series(final TemporalAggregateParts parts) {
      reader = parts.reader((part, chunk) -> {
        chunks++;
        return TemporalAggregateParts.chunk(stored.get((int) part), chunk);
      });
    }

    private void part(final byte[] part) {
      stored.add(part);
      bytes += part.length;
    }

    /** Reads the group whose parts were added since the last call. */
    private void read(final SplittableRandom random, final long first, final long last, final int points) {
      final long[] ids = new long[stored.size() - firstOfGroup];
      for (int at = 0; at < ids.length; at++) {
        ids[at] = firstOfGroup + at;
      }
      firstOfGroup = stored.size();
      reader.point(ids, first);
      for (int at = 0; at < points; at++) {
        final long point = random.nextLong(first, last);
        final long before = THREADS.getCurrentThreadAllocatedBytes();
        final AggregateSummary answer = reader.point(ids, point);
        allocated += THREADS.getCurrentThreadAllocatedBytes() - before;
        answers = 31 * answers + answer.count();
        for (int lane = 0; lane < answer.lanes(); lane++) {
          answers = 31 * answers + answer.present(lane);
          answers = 31 * answers + answer.min(lane);
          answers = 31 * answers + answer.max(lane);
          answers = 31 * answers + answer.sum(lane).longValue();
        }
      }
    }

    private Work work() {
      return new Work(bytes, chunks, allocated, answers);
    }
  }
}
