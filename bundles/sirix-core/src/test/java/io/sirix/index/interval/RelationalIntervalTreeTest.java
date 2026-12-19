package io.sirix.index.interval;

import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.Test;

import java.util.Objects;
import java.util.TreeMap;
import java.util.function.LongConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RelationalIntervalTreeTest {
  @Test
  void provenGapAvoidsEmptyVirtualLevelsWithoutSkippingTheContainingInterval() {
    final long fork = 1L << 46;
    final long distance = 1L << 44;
    final MemoryStore lower = new MemoryStore() {
      @Override
      public long emptyForkRadius(final long point) {
        return point - fork;
      }
    };
    final MemoryStore upper = new MemoryStore();
    final RelationalIntervalTree tree = new RelationalIntervalTree(48, lower, upper);
    tree.insert(7, fork, 2 * fork - 1);
    final LongArrayList actual = new LongArrayList();
    final PostingChunkConsumer collect = (base, refs, verifyOnly) -> refs.getNodeKeys().forEach(actual::add);
    tree.stabChunks(fork + distance, true, collect);
    assertEquals(LongArrayList.of(7), actual);
    assertTrue(lower.scans + upper.scans <= 3, "the proven empty subtree needs no probe");
    actual.clear();
    lower.scans = upper.scans = 0;
    tree.stabHalfOpenChunks(fork + distance, collect);
    assertEquals(LongArrayList.of(7), actual);
    assertTrue(lower.scans + upper.scans <= 3, "half-open lookup skips the same empty subtree");
    actual.clear();
    lower.scans = upper.scans = 0;
    tree.stabHalfOpenChunks(fork + distance - 1, collect);
    assertEquals(LongArrayList.of(7), actual);
    assertTrue(lower.scans + upper.scans <= 4, "skip the bottom 44 empty levels");
  }

  @Test
  void halfOpenBoundaryAnswers() {
    final MemoryStore lower = new MemoryStore();
    final MemoryStore upper = new MemoryStore();
    final RelationalIntervalTree tree = new RelationalIntervalTree(4, lower, upper);
    tree.insert(1, 1, 8);
    tree.insert(2, 8, 15);
    tree.insert(3, 8, 8);
    tree.insert(4, 7, 9);
    final LongOpenHashSet actual = new LongOpenHashSet();
    tree.stabHalfOpen(8, actual::add);
    assertEquals(LongOpenHashSet.of(2, 4), actual);
    actual.clear();
    tree.stabHalfOpen(15, actual::add);
    assertTrue(actual.isEmpty());
    tree.delete(4, 7, 9);
    tree.stabHalfOpen(8, actual::add);
    assertEquals(LongOpenHashSet.of(2), actual);
  }

  @Test
  void everyHalfOpenPointMatchesTheIndependentPredicateWithinItsProbeBudget() {
    final int height = 5;
    final MemoryStore lower = new MemoryStore();
    final MemoryStore upper = new MemoryStore();
    final RelationalIntervalTree tree = new RelationalIntervalTree(height, lower, upper);
    final int max = (1 << height) - 1;
    for (int lo = 1; lo <= max; lo++) {
      for (int hi = lo; hi <= max; hi++) {
        tree.insert(lo * 64L + hi, lo, hi);
      }
    }
    for (int point = 0; point <= max + 1; point++) {
      final LongArrayList actual = new LongArrayList();
      final LongOpenHashSet expected = new LongOpenHashSet();
      for (int lo = 1; lo <= max; lo++) {
        for (int hi = lo; hi <= max; hi++) {
          if (lo <= point && point < hi) {
            expected.add(lo * 64L + hi);
          }
        }
      }
      lower.scans = upper.scans = 0;
      tree.stabHalfOpen(point, actual::add);
      assertEquals(expected, new LongOpenHashSet(actual));
      assertEquals(expected.size(), actual.size(), "each interval must be emitted only once");
      assertTrue(lower.scans + upper.scans <= height);
    }
    final LongArrayList enumerated = new LongArrayList();
    lower.scans = upper.scans = 0;
    tree.forEachRef(enumerated::add);
    assertEquals(max * (max + 1) / 2, enumerated.size(), "every registration must be enumerated exactly once");
    assertEquals(1, lower.scans + upper.scans, "enumeration must be one ordered-store scan");
  }

  @Test
  void everyRangeAndTieMatchesIndependentPredicatesWithinTheProbeBudget() {
    final int height = 4;
    final int max = (1 << height) - 1;
    final MemoryStore lower = new MemoryStore();
    final MemoryStore upper = new MemoryStore();
    final RelationalIntervalTree tree = new RelationalIntervalTree(height, lower, upper);
    for (int lo = 1; lo <= max; lo++) {
      for (int hi = lo; hi <= max; hi++) {
        tree.insert(lo * 64L + hi, lo, hi);
      }
    }
    for (int start = 0; start <= max + 1; start++) {
      for (int end = start; end <= max + 1; end++) {
        final LongArrayList actual = new LongArrayList();
        final LongOpenHashSet expected = new LongOpenHashSet();
        for (int lo = 1; lo <= max; lo++) {
          for (int hi = lo; hi <= max; hi++) {
            if (lo <= end && start <= hi) {
              expected.add(lo * 64L + hi);
            }
          }
        }
        lower.scans = upper.scans = 0;
        tree.intersect(start, end, actual::add);
        assertEquals(expected, new LongOpenHashSet(actual));
        assertEquals(expected.size(), actual.size(), "each registration is emitted once");
        assertTrue(lower.scans + upper.scans <= 2 * height + 1);
        for (int strict = 0; strict < 4; strict++) {
          final LongOpenHashSet matches = new LongOpenHashSet(actual);
          if ((strict & 1) != 0) {
            tree.startingAt(end, matches::remove);
          }
          if ((strict & 2) != 0) {
            tree.endingAt(start, matches::remove);
          }
          expected.clear();
          expectedRange(max, start, end, strict, expected);
          assertEquals(expected, matches, "strictness " + strict + " window " + start + "," + end);
        }
      }
    }
  }

  private static void expectedRange(final int max, final int start, final int end, final int strict,
      final LongOpenHashSet expected) {
    for (int lo = 1; lo <= max; lo++) {
      for (int hi = lo; hi <= max; hi++) {
        if (((strict & 1) != 0
            ? lo < end
            : lo <= end)
            && ((strict & 2) != 0
                ? start < hi
                : start <= hi)) {
          expected.add(lo * 64L + hi);
        }
      }
    }
  }

  private static class MemoryStore implements OrderedStore {
    private final TreeMap<Long, TreeMap<Long, LongOpenHashSet>> forks = new TreeMap<>();
    private int scans;

    @Override
    public void insert(final long fork, final long endpoint, final long ref) {
      forks.computeIfAbsent(fork, ignored -> new TreeMap<>())
           .computeIfAbsent(endpoint, ignored -> new LongOpenHashSet())
           .add(ref);
    }

    @Override
    public void remove(final long fork, final long endpoint, final long ref) {
      Objects.requireNonNull(Objects.requireNonNull(forks.get(fork)).get(endpoint)).remove(ref);
    }

    @Override
    public void scan(final long fork, final long lo, final long hi, final LongConsumer out) {
      scans++;
      final var endpoints = forks.get(fork);
      if (endpoints != null && lo <= hi) {
        for (final var refs : endpoints.subMap(lo, true, hi, true).values()) {
          refs.forEach(out);
        }
      }
    }

    @Override
    public void scanChunks(final long fork, final long lo, final long hi, final long exclusiveEnd,
        final PostingChunkConsumer out) {
      scan(fork, lo, hi, key -> out.acceptSorted(0, new long[] {key}, 1, false));
    }

    @Override
    public void scanForks(final long lo, final long hi, final LongConsumer out) {
      scans++;
      for (final var endpoints : forks.subMap(lo, true, hi, true).values()) {
        for (final var refs : endpoints.values()) {
          refs.forEach(out);
        }
      }
    }

    @Override
    public void forEachRef(final LongConsumer out) {
      scans++;
      for (final var endpoints : forks.values()) {
        for (final var refs : endpoints.values()) {
          refs.forEach(out);
        }
      }
    }
  }
}
