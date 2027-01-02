/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import com.sun.management.ThreadMXBean;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.foreign.MemorySegment;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What packing and reading a history costs: the memory of the thread, the periods looked at, the
 * vectors.
 */
@Verifies("FMT-241")
final class RevisionListCodecTest {

  /** A commit writes many lists, so an encode allocates only when no list before was as long. */
  @Test
  void theBufferGrowsForALongerListOnly() throws Exception {
    // The codec belongs to its thread. One that encoded before may have a long buffer already.
    final FutureTask<Void> task = new FutureTask<>(RevisionListCodecTest::encodeShortAndLongLists, null);
    final Thread thread = new Thread(task, "fresh-codec");
    thread.start();
    task.get();
  }

  private static void encodeShortAndLongLists() {
    final RevisionListCodec codec = RevisionListCodec.ofThread();
    final int[] list = new int[5_000];
    for (int i = 0; i < list.length; i++) {
      list[i] = i * 400_000;
    }
    final byte[] small = codec.bytes();
    codec.encode(new int[] {1, 2, 3});
    assertSame(small, codec.bytes());
    final int length = codec.encode(list);
    final byte[] grown = codec.bytes();
    assertNotSame(small, grown);
    assertArrayEquals(list, RevisionListCodec.decode(
        MemorySegment.ofArray(Arrays.copyOf(grown, length + RevisionListCodec.SLACK)), 0, length));
    codec.encode(list);
    assertSame(grown, codec.bytes());
  }

  /** The largest gaps there are need the most bytes, a single revision needs two. */
  @Test
  void noListTakesMoreThanTheMostBytes() {
    for (int count = 1; count <= 200; count++) {
      final int gap = (Integer.MAX_VALUE - 300) / 200;
      final int[] list = new int[count];
      for (int i = 0; i < count; i++) {
        list[i] = 300 + i * gap - i * i % 7;
      }
      final byte[] target = new byte[RevisionListCodec.mostBytes(count)];
      final int end = RevisionListCodec.append(list, count, target, 0);
      assertArrayEquals(list,
          RevisionListCodec.decode(MemorySegment.ofArray(Arrays.copyOf(target, end + RevisionListCodec.SLACK)), 0, end),
          "revisions " + count);
    }
  }

  // -------------------------------------------------------------------------------------------
  // The memory of joined lists (FMT-244)
  // -------------------------------------------------------------------------------------------

  /** Bytes that a call allocates beside its result and the few objects of the measurement. */
  private static final long NOTHING_ELSE = 64;

  private static final int LONGEST_KEPT = 8192;

  /** Two packed lists in one segment, and what joining them allocates beside the joined list. */
  private record Pair(MemorySegment source, int ownEnd, int commonEnd, int joinedLength) {

    static Pair of(final int ownCount, final int commonCount) {
      // The own revisions lie behind the common ones, so that the joined list has them all.
      final int[] own = IntStream.range(0, ownCount)
                                 .map(i -> i == 0
                                     ? 1
                                     : 100_000 + i)
                                 .toArray();
      final int[] common = IntStream.range(0, commonCount).map(i -> 10 + i).toArray();
      final byte[] bytes = new byte[RevisionListCodec.mostBytes(ownCount) + RevisionListCodec.mostBytes(commonCount)
          + RevisionListCodec.SLACK];
      final int ownEnd = RevisionListCodec.append(own, ownCount, bytes, 0);
      final int commonEnd = RevisionListCodec.append(common, commonCount, bytes, ownEnd);
      return new Pair(MemorySegment.ofArray(bytes), ownEnd, commonEnd, ownCount + commonCount);
    }

    long allocatedBesideTheResult() {
      final ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      final long before = bean.getCurrentThreadAllocatedBytes();
      final int[] joined = RevisionListCodec.decodeJoined(source, 0, ownEnd, ownEnd, commonEnd);
      final long allocated = bean.getCurrentThreadAllocatedBytes() - before;
      assertEquals(joinedLength, joined.length);
      return allocated - (long) joinedLength * Integer.BYTES;
    }
  }

  private static void onAFreshThread(final Runnable work) throws Exception {
    final FutureTask<Void> task = new FutureTask<>(work, null);
    final Thread thread = new Thread(task, "fresh-codec");
    thread.start();
    task.get();
  }

  /** A lookup of a joined list allocates its record alone, once the thread has read one as long. */
  @ParameterizedTest
  @ValueSource(ints = {1, 32, 33, LONGEST_KEPT})
  void bothPartsOfAJoinedListAreReadIntoMemoryOfTheThread(final int count) throws Exception {
    onAFreshThread(() -> {
      for (final Pair pair : new Pair[] {Pair.of(count, 20), Pair.of(2, count)}) {
        pair.allocatedBesideTheResult();
        final long again = pair.allocatedBesideTheResult();
        assertTrue(again <= NOTHING_ELSE, again + " bytes beside a joined list with a part of " + count);
      }
    });
  }

  /** The first memory of a thread holds an own part of 32 revisions and a common list of 256. */
  @Test
  void theFirstMemoryIsUsedToItsEnd() throws Exception {
    onAFreshThread(() -> {
      Pair.of(1, 12).allocatedBesideTheResult();
      final long first = Pair.of(32, 256).allocatedBesideTheResult();
      assertTrue(first <= NOTHING_ELSE, first + " bytes");
    });
  }

  /** Lists that grow from commit to commit would otherwise get new memory with each revision. */
  @Test
  void memoryThatIsTooSmallDoubles() throws Exception {
    onAFreshThread(() -> {
      Pair.of(33, 12).allocatedBesideTheResult();
      final long own = Pair.of(64, 12).allocatedBesideTheResult();
      assertTrue(own <= NOTHING_ELSE, own + " bytes for an own part of 64 after one of 33");
      Pair.of(1, 257).allocatedBesideTheResult();
      final long common = Pair.of(1, 512).allocatedBesideTheResult();
      assertTrue(common <= NOTHING_ELSE, common + " bytes for a common list of 512 after one of 257");
    });
  }

  /** One very long history must not stay in the memory of every thread that read it. */
  @Test
  void aListOfMoreThan8192RevisionsLeavesNoMemoryBehind() throws Exception {
    onAFreshThread(() -> {
      final Pair longCommon = Pair.of(1, LONGEST_KEPT + 1);
      longCommon.allocatedBesideTheResult();
      assertTrue(longCommon.allocatedBesideTheResult() >= (long) LONGEST_KEPT * Integer.BYTES);
      // Memory of the thread still has the size of its first use.
      final long grown = Pair.of(1, 1_000).allocatedBesideTheResult();
      assertTrue(grown >= 1_000L * Integer.BYTES, "a common list of 1,000 revisions found " + grown);
    });
  }

  // -------------------------------------------------------------------------------------------
  // Periods
  // -------------------------------------------------------------------------------------------

  /** Bit 62 - 2 p stands for period p. */
  private static boolean isCandidate(final long candidates, final int period) {
    return (candidates >>> 62 - 2 * period & 1) != 0;
  }

  private static long candidatesOf(final int... gaps) {
    final int[] list = new int[gaps.length + 1];
    list[0] = 5;
    for (int i = 0; i < gaps.length; i++) {
      list[i + 1] = list[i] + gaps[i] + 1;
    }
    final RevisionListCodec codec = RevisionListCodec.ofThread();
    codec.measureBlock(list, 1, gaps.length);
    return codec.periodCandidates();
  }

  /**
   * Every period that holds is among the candidates, or a list would take more bytes than it needs.
   */
  @Test
  void aPeriodThatHoldsIsLookedAt() {
    for (int period = 1; period <= 31; period++) {
      final int[] gaps = new int[32];
      for (int i = 0; i < gaps.length; i++) {
        gaps[i] = i % period * 5 % 11;
      }
      assertTrue(isCandidate(candidatesOf(gaps), period), "period " + period);
      gaps[0] = 3;
      assertTrue(isCandidate(candidatesOf(gaps), period), "period " + period + " behind a gap that stands alone");
    }
  }

  /** Most lists have no period, and then none is looked at: the last four gaps say so together. */
  @Test
  void aPeriodThatOneOfTheLastFourGapsContradictsIsNotLookedAt() {
    for (int contradicting = 28; contradicting < 32; contradicting++) {
      final int[] gaps = new int[32];
      gaps[contradicting] = 1;
      final long candidates = candidatesOf(gaps);
      // The first gap of a group may stand alone, so it contradicts no period.
      for (int period = 1; period < contradicting; period++) {
        assertFalse(isCandidate(candidates, period), "period " + period + " with an odd gap at " + contradicting);
      }
    }
    // Only the last four are asked: one more would cost each list a further step.
    final int[] gaps = new int[32];
    gaps[26] = 1;
    assertTrue(isCandidate(candidatesOf(gaps), 1));
  }

  /**
   * The history of a node that changes in every ninth revision or more often and missed one change.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7, 8})
  void aMissedChangeOfARegularNodeContradictsItsPeriod(final int gap) {
    final int[] gaps = new int[32];
    Arrays.fill(gaps, gap);
    gaps[30] = 2 * gap + 1;
    assertFalse(isCandidate(candidatesOf(gaps), 1), "gaps of " + gap);
  }

  /** A repetition covers at least eight gaps that it does not hold. */
  @Test
  void aPeriodLeavesEightGapsToRepeat() {
    assertEquals(0, RevisionListCodec.longestPeriod(8));
    assertEquals(1, RevisionListCodec.longestPeriod(9));
    assertEquals(31, RevisionListCodec.longestPeriod(39));
    assertEquals(32, RevisionListCodec.longestPeriod(40));
    assertEquals(32, RevisionListCodec.longestPeriod(2_048));
  }

  // -------------------------------------------------------------------------------------------
  // Vectors
  // -------------------------------------------------------------------------------------------

  /**
   * Only lists of 64 revisions and more take vectors, so only they bring a process nearer to them.
   */
  @Test
  void shortListsDoNotBringAProcessNearerToVectors() {
    try {
      for (final int count : new int[] {63, 64}) {
        final int[] list = IntStream.range(0, count).map(i -> 3 * i + i % 2).toArray();
        final byte[] bytes = new byte[RevisionListCodec.mostBytes(count) + RevisionListCodec.SLACK];
        final int end = RevisionListCodec.append(list, count, bytes, 0);
        BitUnpackSimd.setWarmupRemainingForTesting(1);
        assertArrayEquals(list, RevisionListCodec.decode(MemorySegment.ofArray(bytes), 0, end));
        assertEquals(count == 64, BitUnpackSimd.vectorProfitable(64), "after a list of " + count);
      }
    } finally {
      BitUnpackSimd.resetWarmupForTesting();
    }
  }
}
