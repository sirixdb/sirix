/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntComparator;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The order of a bulk build does not depend on the threads that help to find it (TXN-707). */
@Verifies("TXN-707")
final class BoundedParallelSortTest {

  private static final Executor THREADS = task -> Thread.ofPlatform().daemon().start(task);

  private enum Shape {
    RANDOM, FEW_VALUES, ASCENDING, DESCENDING, EQUAL, ORGAN_PIPE, CYCLIC;

    int[] values(final int size, final long seed) {
      final Random random = new Random(seed);
      final int[] values = new int[size];
      for (int i = 0; i < size; i++) {
        values[i] = switch (this) {
          case RANDOM -> random.nextInt();
          case FEW_VALUES -> random.nextInt(3);
          case ASCENDING -> i;
          case DESCENDING -> -i;
          case EQUAL -> 7;
          case ORGAN_PIPE -> Math.min(i, size - i);
          case CYCLIC -> i % 100;
        };
      }
      return values;
    }

    /** The entries of an index: the same order without equal values, the numbers from 0 on. */
    int[] entries(final int size, final long seed) {
      final int[] values = values(size, seed);
      final long[] ranked = new long[size];
      for (int i = 0; i < size; i++) {
        ranked[i] = (long) values[i] << 32 | i;
      }
      Arrays.sort(ranked);
      for (int rank = 0; rank < size; rank++) {
        values[(int) ranked[rank]] = rank;
      }
      return values;
    }
  }

  private enum Pool {
    HEALTHY {
      @Override
      Executor pool() {
        return THREADS;
      }
    },
    LOSES_EVERY_TASK {
      @Override
      Executor pool() {
        return _ -> {
        };
      }
    },
    LOSES_EVERY_SECOND_TASK {
      @Override
      Executor pool() {
        final AtomicInteger tasks = new AtomicInteger();
        return task -> {
          if (tasks.getAndIncrement() % 2 == 0) {
            THREADS.execute(task);
          }
        };
      }
    },
    REFUSES {
      @Override
      Executor pool() {
        return _ -> {
          throw new RejectedExecutionException("injected");
        };
      }
    };

    abstract Executor pool();
  }

  /** The model is the sort of the JDK. */
  @Property(tries = 300)
  void itSortsWhateverBecomesOfTheHelpers(@ForAll final Shape shape, @ForAll final Pool pool,
      @ForAll @IntRange(max = 100_000) final int size, @ForAll @IntRange(max = 16) final int helpers,
      @ForAll final long seed) {
    final int[] values = shape.values(size, seed);
    final int[] expected = values.clone();
    Arrays.sort(expected);
    BoundedParallelSort.sort(values, Integer::compare, pool.pool(), helpers);
    assertArrayEquals(expected, values);
  }

  @Property(tries = 40)
  void sizesAroundTheLimitsAreSorted(@ForAll final Shape shape, @ForAll @IntRange(min = -2, max = 2) final int off,
      @ForAll @IntRange(min = 1, max = 5) final int parts) {
    final int[] values = shape.values(BoundedParallelSort.SEQUENTIAL_SIZE * parts + off, 1L);
    final int[] expected = values.clone();
    Arrays.sort(expected);
    BoundedParallelSort.sort(values, Integer::compare, THREADS, 3);
    assertArrayEquals(expected, values);
  }

  /** The failure of a helper reaches the caller, after every helper has left. */
  @Test
  void theFailureOfTheOrderIsReported() {
    final IllegalStateException failure = new IllegalStateException("injected");
    final AtomicInteger comparisons = new AtomicInteger();
    final IntComparator failing = (a, b) -> {
      if (comparisons.incrementAndGet() == 200_000) {
        throw failure;
      }
      return Integer.compare(a, b);
    };
    assertSame(failure, assertThrows(IllegalStateException.class,
        () -> BoundedParallelSort.sort(Shape.RANDOM.values(100_000, 3L), failing, THREADS, 3)));
    final int after = comparisons.get();
    Thread.yield();
    assertTrue(comparisons.get() == after, "no helper goes on");
  }

  /**
   * Four threads: the largest part is no more than the share of one, so that none has to wait idle.
   */
  @ParameterizedTest
  @EnumSource(Shape.class)
  void noPartIsLargerThanTheShareOfAThread(final Shape shape) {
    final int size = 200_000;
    final int rounds = 20;
    long largest = 0;
    for (int round = 0; round < rounds; round++) {
      largest += largestPart(shape.entries(size, round));
    }
    final long mean = largest / rounds;
    assertTrue(mean <= size / 4, () -> "the largest part has " + mean + " of " + size + " entries");
  }

  /**
   * Values belong to one part if the last pass has compared them, directly or by way of others. Every
   * pass asks for its helpers before it begins, and gets none here.
   */
  private static int largestPart(final int[] entries) {
    final int[] parent = new int[entries.length];
    final IntComparator order = (a, b) -> {
      parent[root(parent, a)] = root(parent, b);
      return Integer.compare(a, b);
    };
    Arrays.setAll(parent, value -> value);
    BoundedParallelSort.sort(entries, order, _ -> Arrays.setAll(parent, value -> value), 3);
    final int[] sizes = new int[parent.length];
    int largest = 0;
    for (int value = 0; value < parent.length; value++) {
      largest = Math.max(largest, ++sizes[root(parent, value)]);
    }
    return largest;
  }

  private static int root(final int[] parent, final int value) {
    int root = value;
    while (parent[root] != root) {
      parent[root] = parent[parent[root]];
      root = parent[root];
    }
    return root;
  }

  /**
   * The parts together cost what one quicksort of all entries costs. One input says little, because
   * the values that split it are chosen by chance; twenty differ by less than the 1 % allowed.
   */
  @ParameterizedTest
  @EnumSource(Shape.class)
  void thePartsCostNoMoreComparisonsThanOneSort(final Shape shape) {
    final long[] comparisons = new long[1];
    final IntComparator counting = (a, b) -> {
      comparisons[0]++;
      return Integer.compare(a, b);
    };
    long alone = 0;
    long inParts = 0;
    for (int round = 0; round < 20; round++) {
      final int[] entries = shape.entries(200_000, round);
      final int[] same = entries.clone();
      comparisons[0] = 0;
      IntArrays.quickSort(same, counting);
      alone += comparisons[0];
      comparisons[0] = 0;
      BoundedParallelSort.sort(entries, counting, _ -> {
      }, 3);
      inParts += comparisons[0];
    }
    assertTrue(inParts <= alone + alone / 100, inParts + " comparisons, one sort makes " + alone);
  }

  /**
   * A task of the pool costs more than it brings for few entries: up to the limit there is none,
   * above it a part has on average half of the limit or more. A pass asks for one helper less than it
   * has elements.
   */
  @ParameterizedTest
  @CsvSource({"0,3,0", "12288,3,0", "12289,3,1", "24576,3,1", "24578,3,4", "49152,3,4",
      // More than four parts for each helper, whatever the size: eight for one, sixteen for three.
      "4000000,0,0", "4000000,1,3", "4000000,3,10"})
  void helpIsAskedForOnlyWhereItPays(final int size, final int helpers, final int tasks) {
    final AtomicInteger asked = new AtomicInteger();
    BoundedParallelSort.sort(Shape.RANDOM.values(size, 1L), Integer::compare, _ -> asked.incrementAndGet(), helpers);
    assertEquals(tasks, asked.get());
  }

  /**
   * The largest values stand where the split looks for one in the middle: the part behind is tiny.
   */
  @Test
  void anInputThatDefeatsTheSplitIsSorted() {
    final int size = 9 * 20_000;
    final int[] values = Shape.RANDOM.entries(size, 1L);
    for (int i = 0; i < size; i += 20_000) {
      values[i] = size + i;
    }
    final int[] expected = values.clone();
    Arrays.sort(expected);
    BoundedParallelSort.sort(values, Integer::compare, THREADS, 3);
    assertArrayEquals(expected, values);
  }

  /** A sort that helpers share is one that several threads really do. */
  @Test
  void helpersTakePart() {
    final Thread caller = Thread.currentThread();
    final CountDownLatch helped = new CountDownLatch(1);
    final IntComparator order = (a, b) -> {
      if (Thread.currentThread() != caller) {
        helped.countDown();
      } else if (helped.getCount() != 0 && comparisonsOfTheCaller++ > 150_000) {
        Thread.yield();
      }
      return Integer.compare(a, b);
    };
    final int[] values = Shape.RANDOM.values(1 << 20, 5L);
    BoundedParallelSort.sort(values, order, THREADS, 3);
    assertTrue(helped.getCount() == 0, "a helper took a part");
  }

  private int comparisonsOfTheCaller;
}
